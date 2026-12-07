"""Read-only audit of the Silver output of the multi-stretch surveys (nothing is written to S3).
    python3 scripts/audit_ms.py batches/multi_stretch_all.txt [report.txt]
Per survey it checks
  1. run log      : latest run log in dlm_logs - SUCCESS or not, #WARNING/#ERROR, key lines (title rows dropped, stretch left out, parts merged ...)
  2. stretch map  : stretch_map.csv - rows per stretch, and whether it is STALE (older than the latest run: the survey was re-run as one)
  3. collisions   : per table (the four *_child_10m + master_chainage): rows with the same (lane, side, start_chainage) = a collision;
                    chainage range of every stretch per lane and the overlap between stretches (metres)
  4. gaps         : holes bigger than 1 km inside a lane (data missing between two chainages)
  5. IDs          : duplicate id / defect_id values, duplicate display_defect_id
  6. DQ           : FAIL rows of dq_report.csv (V9 chainage WARN is a source GPS gap and is not counted)
  7. row total    : sum of all silver tables vs the stretch map
Verdict per survey: OK or CHECK (with the reasons)."""
import csv, io, os, re, sys
from collections import defaultdict
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.common.fs_utils import list_dir, read_file_bytes, read_parquet_df

BASE = "s3://dhms-new-stgae/DHMS/NSV/Silver"
CH_TABLES = ["master_roughness_child_10m", "master_rutting_child_10m", "master_ravelling_10m", "master_cracking_10m", "master_chainage"]
ID_COLS = ["id", "parent_id", "defect_id", "record_id"]
GAP_M = 1000

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")


def tag_of(df):
    """Stretch number of every row, read from the _S<n>_ part of the first ID column that has one (0 = no tag = a single survey)."""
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


def audit(upc, z, p, c):
    root = f"{BASE}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}"
    why = []
    emit(f"\n=== {upc} {z}/{p}/{c}")

    # 1. run log
    logs = sorted(f for f in list_dir(f"{root}/dlm_logs") if re.match(r"run_\d{8}_\d{6}\.log$", f))
    last_log = logs[-1] if logs else None
    if last_log:
        txt = read_text(f"{root}/dlm_logs/{last_log}") or ""
        lines = txt.splitlines()
        ok = any("PIPELINE COMPLETED SUCCESSFULLY" in l for l in lines)
        warn = [l for l in lines if "[WARNING]" in l]
        err = [l for l in lines if "[ERROR]" in l or "Traceback" in l]
        emit(f"  run log {last_log}: {'COMPLETED' if ok else 'NOT COMPLETED'}, {len(warn)} warning(s), {len(err)} error line(s)")
        if not ok: why.append("last run did not complete")
        if err: why.append(f"{len(err)} error line(s) in the log")
        key = re.compile(r"dropped|left out|NOT built|BACKUP PARTS|Shared backup|very same backup|No backup|FAILED|equally complete|matching no Stretch")
        seen = set()
        for l in lines:
            if key.search(l):
                k = re.sub(r"^\S+ \S+ ", "", l)[:170]
                if k not in seen:
                    seen.add(k); emit(f"     {k}")
    else:
        emit("  run log: none found"); why.append("no run log")

    # 2. stretch map
    smap = read_text(f"{root}/dlm_logs/stretch_map.csv")
    smap_rows = list(csv.DictReader(io.StringIO(smap))) if smap else []
    map_sum = sum(int(r["rows"]) for r in smap_rows) if smap_rows else None
    if smap_rows:
        emit(f"  stretch_map: {len(smap_rows)} stretch(es), rows " + ", ".join(f"{r['stretch']}={r['rows']}" for r in smap_rows) + f"  SUM={map_sum}")
    else:
        emit("  stretch_map: none (single survey)")

    # 3-5. tables
    tabs = sorted(f[:-8] for f in list_dir(f"{root}/dlm_kpi_new") if f.endswith(".parquet"))
    total = 0
    per_tag_rows = defaultdict(int)
    for t in tabs:
        try:
            df = read_parquet_df(f"{root}/dlm_kpi_new/{t}.parquet")
        except Exception as e:
            emit(f"  {t}: not read ({str(e)[:60]})"); why.append(f"{t} unreadable"); continue
        total += len(df)
        tg = tag_of(df)
        for k, v in tg.value_counts().items():
            per_tag_rows[int(k)] += int(v)
        for col in ("id", "defect_id"):
            if col in df.columns:
                d = int(df[col].dropna().duplicated().sum())
                if d:
                    emit(f"  ID   {t}.{col}: {d} duplicate value(s)"); why.append(f"{t}.{col} duplicate ids")
        if "display_defect_id" in df.columns:
            dd = df["display_defect_id"].dropna()
            dd = dd[dd.astype(str).str.strip() != ""]
            n = int(dd.duplicated().sum())
            if n:
                emit(f"  ID   {t}.display_defect_id: {n} duplicate value(s)"); why.append(f"{t} duplicate display ids")
        if t not in CH_TABLES or "start_chainage" not in df.columns:
            continue
        df = df.assign(_ch=pd.to_numeric(df["start_chainage"], errors="coerce"), _tag=tg)
        df["_lane"] = df["lane"].astype(str) if "lane" in df.columns else "-"
        key = ["_lane", "_ch"] + (["side"] if "side" in df.columns else [])
        dup = df.dropna(subset=["_ch"]).duplicated(key, keep=False)
        n_dup = int(dup.sum())
        cross = 0
        if n_dup:
            g = df[dup].groupby(key)["_tag"].nunique()
            cross = int((g > 1).sum())
        flag = ""
        if n_dup:
            flag = f"  COLLISION: {n_dup} rows share a (lane, side, chainage); {cross} of those keys sit in different stretches"
            why.append(f"{t}: {n_dup} chainage collision rows ({cross} across stretches)")
        # ranges per lane per stretch, overlaps and gaps
        ov_msgs, gap_msgs = [], []
        for lane, gl in df.groupby("_lane"):
            rng = {int(k): (float(v["_ch"].min()), float(v["_ch"].max())) for k, v in gl.groupby("_tag") if v["_ch"].notna().any()}
            ks = sorted(rng, key=lambda k: rng[k][0])
            for a, b in zip(ks, ks[1:]):
                over = rng[a][1] - rng[b][0]
                if over > 0:
                    ov_msgs.append(f"{lane}: S{a} {int(rng[a][0])}..{int(rng[a][1])} overlaps S{b} {int(rng[b][0])}..{int(rng[b][1])} by {int(over)} m")
            u = gl["_ch"].dropna().sort_values().unique()
            if len(u) > 1:
                dif = pd.Series(u).diff().dropna()
                big = dif[dif > GAP_M]
                if len(big):
                    gap_msgs.append(f"{lane}: {len(big)} gap(s) > 1 km, largest {int(big.max())} m")
        emit(f"  CH   {t}: {len(df)} rows, lanes={df['_lane'].nunique()}, chainage {int(df['_ch'].min())}..{int(df['_ch'].max())}{flag}")
        for m in ov_msgs[:4]:
            emit(f"         overlap {m}"); why.append(f"{t}: stretch ranges overlap")
        for m in gap_msgs[:3]:
            emit(f"         gap     {m}")
        if gap_msgs:
            why.append(f"{t}: gaps > 1 km")
    emit(f"  tables: {len(tabs)}, rows in all tables: {total}" + (f", per stretch tag: {dict(sorted(per_tag_rows.items()))}" if len(per_tag_rows) > 1 or 0 not in per_tag_rows else ""))
    if map_sum is not None and last_log and smap:
        if map_sum != total:
            emit(f"  ROW TOTAL differs: stretch_map SUM {map_sum} vs tables {total} (stale map, or the survey was re-run as one)")
            why.append("stretch_map sum != table rows")

    # 6. DQ
    dq = read_text(f"{root}/dlm_logs/dq_report.csv")
    if dq:
        d = pd.read_csv(io.StringIO(dq))
        bad = d[d["status"].astype(str).str.upper() == "FAIL"]
        warn = d[(d["status"].astype(str).str.upper() == "WARN") & ~d["section"].astype(str).str.contains("V9")]
        emit(f"  DQ: {len(d)} checks, {len(bad)} FAIL, {len(warn)} WARN (non V9)")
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
