"""Read-only (G9): list backup lane rows whose End_Chainage - Start_Chainage is longer than the 10 m template segment.
    python3 scripts/inspect_long_rows.py batches/g9_diag.txt [out.txt]
Per UPC and defect file: rows, how many are longer than 10 m, the longest, and the first few such rows (lane, start, end,
value columns). Nothing is written to S3."""
import argparse, os, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.ingestion.backup_loader import load_backup_lane_parquets

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    emit(f"=== {upc} {z}/{p}/{c}   backup base: ...{s.backup_base_dir[-90:]}")
    for suf in ("_Roughness_IRI.parquet", "_Rutting.parquet", "_Raveling.parquet", "_Cracking.parquet"):
        df, _ = load_backup_lane_parquets(s.backup_base_dir, suf)
        if df is None or df.empty:
            emit(f"  {suf}: empty"); continue
        sc = next((x for x in df.columns if str(x).lower() == "start_chainage"), None)
        ec = next((x for x in df.columns if str(x).lower() == "end_chainage"), None)
        lane = next((x for x in df.columns if str(x).lower() in ("lane", "source_lane_folder")), None)
        if sc is None or ec is None:
            emit(f"  {suf}: {len(df)} rows, no Start/End_Chainage columns: {list(df.columns)[:12]}"); continue
        st, en = pd.to_numeric(df[sc], errors="coerce"), pd.to_numeric(df[ec], errors="coerce")
        ln = (en - st).abs()
        long_ = ln > 10 + 1e-6
        emit(f"  {suf}: {len(df)} rows, {int(long_.sum())} longer than 10 m, longest {ln.max():.0f} m, start range {st.min():.0f}..{st.max():.0f}")
        if long_.any():
            keep = [x for x in (lane, sc, ec) if x] + [x for x in df.columns if str(x) in ("BI m/km", "RoughnessIndex", "IRI", "LaneIri", "Rutting Average", "Raveling_Area_m2", "Percent_Area", "Area_Sum")]
            sample = df.loc[long_, keep].assign(len_m=ln[long_]).sort_values("len_m", ascending=False).head(6)
            emit(sample.to_string(index=False)[:900])
    emit()
if out: out.close()
