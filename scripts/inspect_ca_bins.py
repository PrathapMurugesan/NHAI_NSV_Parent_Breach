"""Read-only (G9): replay the CA-interval binning on the backup Roughness lanes and list the bins whose
(max End_Chainage - min Start_Chainage) is longer than the interval.
    python3 scripts/inspect_ca_bins.py batches/g9_diag.txt [interval_m=1000] [out.txt]
For each offending (lane, bin): number of rows, min start, max end, and the rows around the largest gap / the offset rows.
Nothing is written to S3."""
import argparse, os, sys
import numpy as np
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.ingestion.backup_loader import load_backup_lane_parquets

iv = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
out = open(sys.argv[3], "w", encoding="utf-8") if len(sys.argv) > 3 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    df, _ = load_backup_lane_parquets(s.backup_base_dir, "_Roughness_IRI.parquet")
    emit(f"=== {upc}  interval {iv} m  backup rows {len(df)}  base ...{s.backup_base_dir[-70:]}")
    lane = "Lane" if "Lane" in df.columns else "Source_Lane_Folder"
    st = pd.to_numeric(df["Start_Chainage"], errors="coerce"); en = pd.to_numeric(df["End_Chainage"], errors="coerce")
    d = pd.DataFrame({"lane": df[lane], "s": np.minimum(st, en), "e": np.maximum(st, en)}).dropna()
    emit(f"  chainage {d.s.min():.0f}..{d.e.max():.0f}; rows per lane: {d.lane.value_counts().to_dict()}")
    d["bin"] = (d.s // iv) * iv
    g = d.groupby(["lane", "bin"]).agg(n=("s", "size"), smin=("s", "min"), emax=("e", "max")).reset_index()
    g["len"] = g.emax - g.smin
    emit(f"  bins: {len(g)} (lane x bin); bins longer than {iv} m: {int((g.len > iv).sum())}")
    bad = g[g.len > iv].sort_values("len", ascending=False)
    emit(bad.head(12).to_string(index=False))
    for _, b in bad.head(3).iterrows():
        m = d[(d.lane == b.lane) & (d.bin == b.bin)].sort_values("s")
        gaps = m.s.diff()
        emit(f"  -- lane {b.lane} bin {b.bin:.0f}: {len(m)} rows; step between starts: min {gaps.min():.0f}, max {gaps.max():.0f}; distinct offsets (start % 10): {sorted((m.s % 10).unique())[:6]}")
        emit("     first rows: " + str(m.head(3)[["s", "e"]].values.tolist()) + "  last rows: " + str(m.tail(3)[["s", "e"]].values.tolist()))
    emit()
if out: out.close()
