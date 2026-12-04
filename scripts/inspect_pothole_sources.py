"""Read-only (G8): for each UPC, what pothole data exists in Bronze Source=NSV and what Silver's own loaders read from it.
    python3 scripts/inspect_pothole_sources.py batches/g8_diag.txt [out.txt]
Per UPC (compact): SILVER-LOAD line (rows the D4 and D2 loaders return today), then each distinct pothole-named parquet
(basename tail, rows, ALL columns, first row) and the D2 sheets that score >= 0.85. The last block is a one-line-per-UPC table.
Nothing is written to S3."""
import argparse, os, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.common.fs_utils import walk_files, read_parquet_df
from src.ingestion.d4_loader import load_d4_potholes
from src.processing.pothole import load_d2_potholes_any_date, _pothole_sheet_score

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

table = []
for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    root = s.bronze_nsv_root or os.path.join(s.bronze_s3_root, "Source=NSV")
    base = f"{root.rstrip('/')}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}"
    files = walk_files(base)
    try: n4 = len(load_d4_potholes(s.d4_dir))
    except Exception as e: n4 = f"ERR {e}"
    try:
        d2df, d2f = load_d2_potholes_any_date(s.d2_dir); n2 = len(d2df)
    except Exception as e: n2, d2f = f"ERR {e}", None
    emit(f"=== {upc} {z}/{p}/{c}  SILVER-LOAD d4={n4} d2={n2}  d2_file={(d2f or '-')[-70:]}")
    seen, kinds = set(), set()
    d3 = None   # (kind, n) from the D3 pothole shape file
    for f in sorted(files):
        if not (f.endswith(".parquet") and "pothole" in f.lower()): continue
        name = os.path.basename(f)
        d = "D4" if "Deliverable - 4" in f else "D3" if "Deliverable - 3" in f else "D2" if "Deliverable - 2" in f else "??"
        key = (d, f.split("/Deliverable=")[0][-24:], name)
        if key in seen: continue
        seen.add(key); kinds.add(d)
        try:
            df = read_parquet_df(f)
            part = "/".join(x for x in f.split("/") if x.startswith(("year=", "month=", "day=")))
            resolved = s.d4_dir if d == "D4" else s.d2_dir if d == "D2" else ""
            where = "IN-resolved-dir" if resolved and f.startswith(resolved.rstrip("/") + "/") else ("other-date" if d != "D3" else "")
            extra = ""
            if d == "D3":
                cc = next((c for c in df.columns if str(c).lower().replace("\n", " ").strip() in ("no. of potholes", "count", "no of potholes")), None)
                if cc is not None:
                    v = pd.to_numeric(df[cc], errors="coerce")
                    extra = f"  count col '{cc}': segments>0 = {int((v > 0).sum())}, total = {int(v.fillna(0).sum())}"
                    d3 = ("count", int(v.fillna(0).sum()))
                elif "Condition" in df.columns:
                    extra = "  Condition: " + str(df["Condition"].astype(str).str.slice(0, 24).value_counts().head(3).to_dict())
                    cond = df["Condition"].astype(str).str.lower()
                    d3 = ("cond", int((~cond.str.contains("very good") | cond.str.contains(r"\([1-9]")).sum()))
            emit(f"  [{d}] {part} {where} ...{name[-55:]}  rows={len(df)}{extra}")
            if d != "D3":
                emit(f"       cols={list(df.columns)}")
        except Exception as e:
            emit(f"  [{d}] ...{name[-75:]} unreadable: {e}")
    d2sc = sorted({(round(_pothole_sheet_score(os.path.basename(f)), 2), os.path.basename(f)[-60:])
                   for f in files if "Deliverable - 2" in f and f.endswith(".parquet")}, reverse=True)[:2]
    emit(f"  top D2 sheet scores (need >=0.85): {d2sc}")
    emit()
    if (isinstance(n4, int) and n4 > 0) or (isinstance(n2, int) and n2 > 0):
        verdict = "OK: Silver loads pothole records"
    elif d3 is None:
        verdict = "NO D3 pothole file and no records - Bronze gap?"
    elif d3[1] == 0:
        verdict = "NO POTHOLES: D3 shows none (empty master_pothole is correct)"
    else:
        verdict = f"BRONZE GAP: D3 shows {d3[1]} {'potholes' if d3[0] == 'count' else 'non-Very-Good segments'} but no D2/D4 record sheet"
    table.append((upc, f"{z}/{p}/{c}", n4, n2, verdict))
emit("##### SUMMARY upc | z/p/c | d4_rows | d2_rows(after earlier-upload search) | verdict")
for r in table: emit("SUM " + " | ".join(map(str, r)))
if out: out.close()
