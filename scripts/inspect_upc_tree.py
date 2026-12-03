"""Read-only (G7): show what is really stored under .../UPC=<UPC>/ in Bronze (both Source=NSV and Source=NSV_Backup):
distinct sub-folders (first N levels) with file counts and a few sample file names.
    python3 scripts/inspect_upc_tree.py batches/g7_tree.txt [out.txt] [depth=6]
One UPC prefix per line (no bucket scan). Nothing is written to S3."""
import argparse, os, sys
from collections import defaultdict
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.common.fs_utils import walk_files

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
depth = int(sys.argv[3]) if len(sys.argv) > 3 else 6
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    for name, root in (("NSV", s.bronze_nsv_root or os.path.join(s.bronze_s3_root, "Source=NSV")),
                       ("NSV_Backup", s.bronze_nsv_backup_root or os.path.join(s.bronze_s3_root, "Source=NSV_Backup"))):
        base = f"{root.rstrip('/')}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}"
        files = walk_files(base)
        emit(f"=== {upc} {z}/{p}/{c}  Source={name}: {len(files)} object(s)")
        d, ex = defaultdict(int), {}
        for f in files:
            rel = f[len(base) + 1:].split("/")
            key = "/".join(rel[:-1][:depth]) or "(directly under UPC=)"
            d[key] += 1; ex.setdefault(key, rel[-1])
        for k in sorted(d)[:40]:
            emit(f"  {k}   [{d[k]} files, e.g. {ex[k][:70]}]")
        if len(d) > 40: emit(f"  ... {len(d) - 40} more folders")
        emit()
if out: out.close()
