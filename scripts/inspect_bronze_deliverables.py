"""Read-only diagnosis: which Bronze deliverable folders/files exist for each survey, and what the Silver run built.
    python3 scripts/inspect_bronze_deliverables.py <batch file> [out.txt]
Per survey prints: D1..D4 folder (exists? file names), backup lanes + per-defect file counts, and the row counts of
master_chainage / geometry_parent / geometry_child in Silver (dlm_kpi_new). Nothing is written to Bronze/Silver."""
import argparse, io, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.ingestion.backup_loader import discover_lane_folders
from src.common.fs_utils import list_dir, path_exists, read_parquet_df

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

SILVER = os.getenv("SILVER_ROOT", "s3://dhms-new-stgae/DHMS/NSV/Silver").rstrip("/")
for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    emit(f"=== {upc} {z}/{p}/{c}")
    for name, path in (("D1", s.d1_dir), ("D2", s.d2_dir), ("D3", s.d3_dir), ("D4", s.d4_dir)):
        if not path_exists(path):
            emit(f"  {name}: MISSING folder"); continue
        files = sorted(list_dir(path))
        emit(f"  {name}: {len(files)} entries  {[f[:60] for f in files[:6]]}")
    lanes = discover_lane_folders(s.backup_base_dir)
    emit(f"  backup lanes: {lanes}")
    for lane in lanes[:1]:
        fl = sorted(list_dir(f"{s.backup_base_dir}/Lane={lane}"))
        emit(f"  backup Lane={lane} files: {[f[-40:] for f in fl]}")
    base = f"{SILVER}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}/dlm_kpi_new"
    tabs = [x for x in list_dir(base) if x.endswith(".parquet")] if path_exists(base) else []
    emit(f"  silver tables: {len(tabs)}")
    for tname in ("master_chainage", "geometry_parent", "geometry_child"):
        try:
            emit(f"    {tname}: {len(read_parquet_df(f'{base}/{tname}.parquet'))} rows")
        except Exception as e:
            emit(f"    {tname}: not readable ({str(e)[:60]})")
    emit()
if out: out.close()
