"""Read-only (G8): for each UPC show where pothole data lives in Bronze Source=NSV and what Silver resolved.
    python3 scripts/inspect_pothole_sources.py batches/g8_diag.txt [out.txt]
Per UPC: resolved D2/D4 dirs (+ whether they exist), every parquet under the UPC whose name has 'pothole' (rows, key columns),
the D4 / D2 file lists, and a verdict. Nothing is written to S3."""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.common.fs_utils import walk_files, list_dir, read_parquet_df
from src.processing.pothole import _pothole_sheet_score

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

def short(p, base): return p[len(base) + 1:] if p.startswith(base) else p

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    root = s.bronze_nsv_root or os.path.join(s.bronze_s3_root, "Source=NSV")
    base = f"{root.rstrip('/')}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}"
    files = walk_files(base)
    emit(f"=== {upc} {z}/{p}/{c}: {len(files)} object(s) under Source=NSV")
    emit(f"  resolved d4: {short(s.d4_dir, base)}")
    emit(f"  resolved d2: {short(s.d2_dir, base)}")
    d4f = [f for f in files if "Deliverable - 4" in f]
    d2f = [f for f in files if "Deliverable - 2" in f]
    emit(f"  D4 files: {len(d4f)}  " + "; ".join(sorted({os.path.basename(f)[:60] for f in d4f})[:6]))
    emit(f"  D2 files: {len(d2f)}")
    pot = [f for f in files if f.endswith(".parquet") and "pothole" in f.lower()]
    verdict = "NO pothole-named parquet anywhere"
    for f in pot:
        try:
            df = read_parquet_df(f)
            info = f"{len(df)} rows; cols={list(df.columns)[:10]}"
        except Exception as e:
            info = f"unreadable: {e}"
        emit(f"  POTHOLE FILE {short(f, base)[-150:]} -> {info}")
        verdict = "pothole file(s) exist - see rows"
    d2score = sorted(((_pothole_sheet_score(os.path.basename(f)), os.path.basename(f)[-70:]) for f in d2f if f.endswith(".parquet")), reverse=True)[:3]
    emit(f"  best D2 sheet scores (need >=0.85): {d2score}")
    emit(f"  VERDICT: {verdict}")
    emit()
if out: out.close()
