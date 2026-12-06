"""Read-only: for surveys whose stretches share ONE backup (AS 01004, MH 11001 C/1/1) - does each stretch have its own data?
    python3 scripts/inspect_shared.py batches/ms_shared.txt [out.txt]
Per NSV Stretch= folder: Deliverable files (count, total bytes, short hash of the names+sizes), the D1 LRMS chainage range, the D4
pothole chainage range. Per backup branch: chainage range of the first lane (roughness). Two stretches with the same D-file hash hold the
very same deliverables; ranges show whether the backup covers each stretch. Nothing is written to S3."""
import argparse, os, sys, zlib
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.common.fs_utils import list_dir, read_parquet_df
from src.ingestion.stretches import _nsv_stretches, _backup_branches, cluster_names

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

def rng(series):
    import pandas as pd
    s = pd.to_numeric(series, errors="coerce").dropna()
    return f"{int(s.min())}..{int(s.max())} (n={len(s)})" if len(s) else "none"

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    emit(f"\n=== {upc} {z}/{p}/{c}")
    for (date, name), dirs in sorted(_nsv_stretches(s.nsv_upc_root).items()):
        emit(f"  NSV {date} Stretch={name[:110]}")
        for d in sorted(dirs):
            files = sorted(f for f in list_dir(dirs[d]) if f.endswith(".parquet"))
            h = format(zlib.crc32("|".join(files).encode()) & 0xFFFFFF, "06x")
            emit(f"     D{d}: {len(files)} files, names-hash={h}")
        try:
            from src.ingestion.d1_loader import load_d1_context
            ctx = load_d1_context(dirs[1], upc)
            emit(f"     D1 LRMS chainage: {rng(ctx.lrms_lookup['chainage'])}")
        except Exception as e:
            emit(f"     D1 LRMS chainage: not read ({str(e)[:70]})")
        try:
            from src.ingestion.d4_loader import load_d4_potholes
            pot = load_d4_potholes(dirs[4])
            emit(f"     D4 potholes: {len(pot)} rows, Start_Chainage {rng(pot['Start_Chainage']) if len(pot) else 'none'}")
        except Exception as e:
            emit(f"     D4 potholes: not read ({str(e)[:70]})")
    for b in _backup_branches(s.backup_upc_root):
        try:
            lanes = sorted(x for x in list_dir(b["branch"]) if x.startswith("Lane="))
            ld = f"{b['branch']}/{lanes[0]}"
            f = next(x for x in sorted(list_dir(ld)) if x.lower().endswith("_roughness_iri.parquet"))
            df = read_parquet_df(f"{ld}/{f}")
            emit(f"  BACKUP {b['project'][:60]} | {b['date']} | lanes={len(lanes)} | chainage {rng(df['Start_Chainage'])}")
        except Exception as e:
            emit(f"  BACKUP {b['project'][:60]} (not read: {str(e)[:50]})")
if out: out.close()
