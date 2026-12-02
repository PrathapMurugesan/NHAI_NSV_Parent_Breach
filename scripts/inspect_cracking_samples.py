"""Read-only: per column of the first lane's *_Cracking.parquet print non-null count, min, max and first values.
Compare the UPC layouts (G5) with a UPC that works. python3 scripts/inspect_cracking_samples.py <batch file> [out.txt]"""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
from config.settings import PipelineSettings
from src.ingestion.backup_loader import discover_lane_folders
from src.common.fs_utils import list_dir, read_parquet_df

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    emit(f"=== {upc} {z}/{p}/{c}")
    for lane in discover_lane_folders(s.backup_base_dir)[:2]:   # first two lanes
        lp = f"{s.backup_base_dir}/Lane={lane}"
        for f in sorted(list_dir(lp)):
            if f.endswith(".parquet") and "_cracking.parquet" in f.lower():
                df = read_parquet_df(f"{lp}/{f}")
                emit(f"  Lane={lane} rows={len(df)}")
                for col in df.columns:
                    sr = df[col]; nn = sr.notna().sum()
                    if nn == 0: continue
                    num = pd.to_numeric(sr, errors="coerce")
                    rng = f"min={num.min():.4g} max={num.max():.4g}" if num.notna().sum() > nn * 0.5 else "text"
                    emit(f"    {str(col)[:34]!r:38} nonnull={nn:<7} {rng:34} first={list(sr.dropna().astype(str).head(3).str[:18])}")
    emit()
