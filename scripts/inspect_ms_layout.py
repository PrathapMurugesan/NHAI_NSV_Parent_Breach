"""Read-only: how every survey of a multi-stretch batch is laid out in Bronze - ALL backup branches and ALL NSV stretch folders.
    python3 scripts/inspect_ms_layout.py batches/multi_stretch_all.txt [out.txt]
Per backup branch: upload date, Project= / Pavement= / Variant=, lanes, number of defect files, first lane's Roughness_IRI rows,
Start_Chainage range and a short DATA HASH (two branches with the same hash hold the very same data).
Per NSV Stretch= folder: upload date and the Deliverables found. Nothing is written to S3."""
import argparse, os, re, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings, _branch_inventory
from src.common.fs_utils import list_dir, read_parquet_df, walk_files

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

def last(p): return p.rstrip("/").split("/")[-1]

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    emit(f"\n=== {upc} {z}/{p}/{c}")
    emit("  -- BACKUP branches")
    try:
        inv = _branch_inventory(s.backup_upc_root)
    except Exception as e:
        emit(f"  ERROR {e}"); inv = {}
    root = s.backup_upc_root.rstrip("/\\").replace("\\", "/")
    for br in sorted(inv):
        rel = br.replace("\\", "/")[len(root):].lstrip("/")
        info = ""
        try:
            lanes = sorted(last(d) for d in list_dir(br) if last(d).startswith("Lane="))
            ld = f"{br}/{lanes[0]}"
            f = next(x for x in sorted(list_dir(ld)) if x.lower().endswith("_roughness_iri.parquet"))
            df = read_parquet_df(f"{ld}/{f}")
            h = format(int(pd.util.hash_pandas_object(df, index=False).sum()) & 0xFFFFFF, "06x")
            info = f"lanes={[l[5:] for l in lanes]} rough_rows={len(df)} ch={int(df['Start_Chainage'].min())}..{int(df['Start_Chainage'].max())} hash={h}"
        except Exception as e:
            info = f"(roughness not read: {str(e)[:60]})"
        emit(f"   {rel[-150:]}")
        emit(f"        defect files={len(inv[br]['defects'])} patching={inv[br]['patching']}  {info}")
    emit("  -- NSV stretch folders")
    seen = {}
    for f in walk_files(s.nsv_upc_root.rstrip("/\\")):
        n = f.replace("\\", "/")
        m = re.search(r"(year=\d+/month=\d+/day=\d+)/(?:Stretch=([^/]+)/)?Deliverable=Deliverable - (\d)", n)
        if m:
            seen.setdefault((m.group(1), m.group(2) or "(no Stretch= folder)"), set()).add(int(m.group(3)))
    for (d, nm), ds in sorted(seen.items()):
        emit(f"   {d}  Stretch={nm[:140]}  D={sorted(ds)}")
if out: out.close()
