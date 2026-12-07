"""Read-only audit of the Silver output of the multi-stretch surveys (nothing is written to S3).
    python3 scripts/audit_ms.py batches/multi_stretch_all.txt [report.txt]
Per survey:
  1. run log      : the latest COMPLETED run in dlm_logs (later interrupted runs are listed but do not count), warnings, key lines
  2. stretch map  : rows per stretch; STALE when the tables no longer match it (the survey was re-run later as one)
  3. stretches    : chainage range per stretch per lane. A chainage seen in two stretches is only a problem when the VALUES are the same:
                    the same lane + chainage in two stretches is normal for separate roads (km 0-75 of NH-347 and of NH-547) and for the few
                    metres at a stretch boundary. For every such pair the script compares the values: ~100 % equal = the same data was
                    written twice (DUPLICATED), otherwise = different data (fine).
  4. ranges       : stretches whose chainage ranges lie far apart (> 100 km) = an offset / unit problem in the source
  5. IDs          : the same id / defect_id in two different stretches (impossible with the S<n> tag unless a table is not tagged)
  6. DQ           : FAIL rows (V9 chainage WARN = source GPS gap, not counted)
  7. row total    : sum of all tables vs the stretch map
Verdict per survey: OK or CHECK (with the reasons)."""
import csv, io, os, re, sys
from collections import defaultdict
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.common.fs_utils import list_dir, read_file_bytes, read_parquet_df

BASE = "s3://dhms-new-stgae/DHMS/NSV/Silver"
CH_TABLES = ["master_roughness_child_10m", "master_rutting_child_10m", "master_ravelling_10m", "master_cracking_10m"]
ID_COLS = ["id", "parent_id", "defect_id", "record_id"]
VALUE_PREF = ["iri_value", "metric_value", "cracking_pct", "ravelling_pct", "rutting_mm", "roughness_iri", "pci"]
SKIP_VAL = ("chainage", "id", "lat", "lon", "length", "width", "interval", "count", "year", "date", "ts", "n_")
BOUNDARY_M = 500           # an overlap up to this size is a stretch boundary
FAR_M = 100_000            # stretch ranges further apart than this look wrong

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")


def tag_of(df):
    """Stretch number of every row (the _S<n>_ part of the first ID column that has one); 0 = no tag."""
    tag = pd.Series(0, index=df.index)
    for c in ID_COLS:
        if c in df.columns:
            t = df[c].astype(str).str.extract(r"_S(\d+)_", expand=False)
            tag = tag.where(t.isna(), pd.to_numeric(t, errors="coerce").fillna(0).astype(int))
            if (tag > 0).any():
                break
    return tag


def read_text(path):
    try:
        return read_file_bytes(path).decode("utf-8", "replace")
    except Exception:
        return None


def value_cols(df):
    pref = [c for c in VALUE_PREF if c in df.columns]
    if pref:
        return pref[:2]
    num = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c]) and not any(s in str(c).lower() for s in SKIP_VAL)]
    return num[:2]


def audit(upc, z, p, c):
    root = f"{BASE}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}"
    why, notes = [], []
    emit(f"\n=== {upc} {z}/{p}/{c}")

    # 1. run log - latest completed run
    logs = sorted(f for f in list_dir(f"{root}/dlm_logs") if re.match(r"run_\d{8}_\d{6}\.log$", f))
    done = None
    skipped = []
    for lg in reversed(logs):
        txt = read_text(f"{root}/dlm_logs/{lg}") or ""
        if "PIPELINE COMPLETED SUCCESSFULLY" in txt:
            done = (lg, txt)
            break
        skipped.append(lg)
    if done:
        lg, txt = done
        lines = txt.splitlines()
        warn = [l for l in lines if "[WARNING]" in l]
        err = [l for l in lines if "[ERROR]" in l or "Traceback" in l]
        emit(f"  run log {lg}: COMPLETED, {len(warn)} warning(s), {len(err)} error line(s)"
             + (f"   (newer run(s) did not complete and are ignored: {', '.join(skipped)})" if skipped else ""))
        if err: why.append(f"{len(err)} error line(s) in the log")
        key = re.compile(r"dropped|left out|NOT built|BACKUP PARTS|Shared backup|very same backup|No backup|FAILED|equally complete")
        seen = set()
        for l in lines:
            if key.search(l):
                k = re.sub(r"^\S+ \S+ ", "", l)[:170]
                if k not in seen:
                    seen.add(k); emit(f"     {k}")
    else:
        emit("  run log: no completed run found"); why.append("no completed run")

    # 2. stretch map
    smap = read_text(f"{root}/dlm_logs/stretch_map.csv")
    smap_rows = list(csv.DictReader(io.StringIO(smap))) if smap else []
    map_sum = sum(int(r["rows"]) for r in smap_rows) if smap_rows else None
    emit("  stretch_map: " + (f"{len(smap_rows)} stretch(es), rows " + ", ".join(f"{r['stretch']}={r['rows']}" for r in smap_rows) + f"  SUM={map_sum}"
                             if smap_rows else "none (single survey)"))

    # 3-5. tables
    tabs = sorted(f[:-8] for f in list_dir(f"{root}/dlm_kpi_new") if f.endswith(".parquet"))
    total = 0
    tag_rows = defaultdict(int)
    untagged_tables = []
    pair_dup, pair_diff, pair_msgs = 0, 0, []
    ranges_by_stretch = defaultdict(lambda: [np.inf, -np.inf])
    for t in tabs:
        try:
            df = read_parquet_df(f"{root}/dlm_kpi_new/{t}.parquet")
        except Exception as e:
            emit(f"  {t}: not read ({str(e)[:60]})"); why.append(f"{t} unreadable"); continue
        total += len(df)
        tg = tag_of(df)
        for k, v in tg.value_counts().items():
            tag_rows[int(k)] += int(v)
        if len(df) and (tg == 0).all():
            untagged_tables.append(t)
        # same id in two stretches
        for col in ("id", "defect_id"):
            if col in df.columns and (tg > 0).any():
                x = pd.DataFrame({"v": df[col].astype(str), "t": tg})[df[col].notna()]
                n = int((x.groupby("v")["t"].nunique() > 1).sum())
                if n:
                    emit(f"  ID   {t}.{col}: {n} value(s) appear in more than one stretch"); why.append(f"{t}.{col} shared between stretches")
        if "display_defect_id" in df.columns:
            dd = df["display_defect_id"].dropna()
            dd = dd[dd.astype(str).str.strip() != ""]
            n = int(dd.duplicated().sum())
            if n:
                emit(f"  ID   {t}.display_defect_id: {n} duplicate value(s)"); why.append(f"{t} duplicate display ids")
        if t == "master_chainage" and len(df) and any(k > 0 for k in tag_rows):
            ck = [c for c in ("nh_number", "section_code", "carriageway", "direction", "lane") if c in df.columns]
            cc = "start_chainage" if "start_chainage" in df.columns else next((c for c in df.columns if "chainage" in c.lower()), None)
            if cc:
                dup = int(df.duplicated([cc] + ck, keep=False).sum())
                emit(f"  master_chainage: {len(df)} rows, no stretch tag; rows sharing {[cc] + ck}: {dup}"
                     + ("  <- two stretches write the same chainage with nothing to tell them apart" if dup else ""))
                if dup: notes.append("master_chainage")
        if t not in CH_TABLES or "start_chainage" not in df.columns:
            continue
        df = df.assign(_ch=pd.to_numeric(df["start_chainage"], errors="coerce"), _tag=tg)
        df["_lane"] = df["lane"].astype(str) if "lane" in df.columns else "-"
        key = ["_lane", "_ch"] + [c for c in ("side", "standard") if c in df.columns]      # a 10 m cell has one row per standard (CA / IRC)
        for k, v in df.groupby("_tag"):
            if v["_ch"].notna().any():
                r = ranges_by_stretch[int(k)]
                r[0], r[1] = min(r[0], float(v["_ch"].min())), max(r[1], float(v["_ch"].max()))
        if t != CH_TABLES[0] or df["_tag"].nunique() < 2:
            if t != CH_TABLES[0]:
                continue
        # cross-stretch pairs: same key in two stretches -> are the values the same?
        vc = value_cols(df)
        tags = sorted(k for k in df["_tag"].unique() if k > 0)
        for i, a in enumerate(tags):
            for b in tags[i + 1:]:
                A = df[df["_tag"] == a].drop_duplicates(key).set_index(key, drop=False)
                B = df[df["_tag"] == b].drop_duplicates(key).set_index(key, drop=False)
                common = A.index.intersection(B.index)
                if not len(common):
                    continue
                ov_m = int(max(0, min(A["_ch"].max(), B["_ch"].max()) - max(A["_ch"].min(), B["_ch"].min())))
                same = None
                if vc:
                    xa, xb = A.loc[common, vc], B.loc[common, vc]
                    eq = np.ones(len(common), dtype=bool)
                    for cc in vc:
                        eq &= np.isclose(pd.to_numeric(xa[cc], errors="coerce").fillna(-9e9).values,
                                         pd.to_numeric(xb[cc], errors="coerce").fillna(-9e9).values)
                    same = float(eq.mean())
                kind = "boundary" if len(common) * 10 <= BOUNDARY_M * 3 else "wide"
                if same is not None and same >= 0.95 and len(common) >= 5:
                    pair_dup += 1
                    why.append(f"S{a} and S{b}: {len(common)} lane/chainage keys hold the SAME values - data written twice?")
                    pair_msgs.append(f"DUPLICATED  {t}: S{a}/S{b} share {len(common)} keys, {same:.0%} equal values on {vc}")
                else:
                    pair_diff += 1
                    pair_msgs.append(f"ok          {t}: S{a}/S{b} share {len(common)} lane/chainage keys ({kind}), values equal on only "
                                     f"{(same if same is not None else float('nan')):.0%} {vc} -> different data")
    for m in pair_msgs[:8]:
        emit(f"  PAIR {m}")
    if ranges_by_stretch:
        rs = sorted((k, v) for k, v in ranges_by_stretch.items() if k > 0)
        emit("  stretch chainage ranges (m): " + ", ".join(f"S{k} {int(v[0])}..{int(v[1])}" for k, v in rs))
        for (ka, va), (kb, vb) in zip(sorted(rs, key=lambda x: x[1][0]), sorted(rs, key=lambda x: x[1][0])[1:]):
            far = vb[0] - va[1]
            if far > FAR_M:
                emit(f"  RANGE S{ka} and S{kb} are {int(far)} m apart - chainage offset / unit problem in the source?")
                why.append(f"S{ka}/S{kb} chainage ranges {int(far/1000)} km apart")
    emit(f"  tables: {len(tabs)}, rows in all tables: {total}"
         + (f", rows per stretch tag: {dict(sorted(tag_rows.items()))}" if any(k > 0 for k in tag_rows) else ""))
    if untagged_tables and any(k > 0 for k in tag_rows):
        emit(f"  tables with no stretch tag (all rows): {untagged_tables}")
    if map_sum is not None and done and map_sum != total:
        emit(f"  ROW TOTAL differs: stretch_map SUM {map_sum} vs tables {total} -> the map is STALE (a later run wrote single-survey tables)")
        why.append("stretch_map stale: tables come from a later single-survey run")

    # 6. DQ
    dq = read_text(f"{root}/dlm_logs/dq_report.csv")
    if dq:
        d = pd.read_csv(io.StringIO(dq))
        bad = d[d["status"].astype(str).str.upper() == "FAIL"]
        emit(f"  DQ: {len(d)} checks, {len(bad)} FAIL")
        for _, r in bad.head(6).iterrows():
            emit(f"     FAIL {r['section']} | {r['check']} | {r.get('scope','')} | failed={r['failed']} | {str(r.get('detail',''))[:80]}")
        if len(bad): why.append(f"{len(bad)} DQ FAIL")
    else:
        emit("  DQ: no dq_report.csv"); why.append("no dq report")
    emit(f"  VERDICT: {'OK' if not why else 'CHECK - ' + '; '.join(dict.fromkeys(why))}")
    return not why


res = {}
for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    try:
        res[(upc, z, p, c)] = audit(upc, z, p, c)
    except Exception as e:
        emit(f"  AUDIT ERROR {e}"); res[(upc, z, p, c)] = False
emit("\n" + "=" * 60 + f"\nSUMMARY: {sum(res.values())} OK, {len(res) - sum(res.values())} CHECK of {len(res)}")
for (upc, z, p, c), ok in res.items():
    emit(f"  {'OK   ' if ok else 'CHECK'} {upc} {z}/{p}/{c}")
if out: out.close()
