"""Read-only: for each survey list EVERY partition under Source=NSV_Backup/.../UPC=<UPC>/ and what defect files it holds.
Silver reads only the latest year/month/day and the first Lane= parent it finds (config/settings.py); if a survey was
delivered twice or has several Project=/Pavement=/Variant= branches, the lane files may sit in a branch Silver never reads.
    python3 scripts/inspect_backup_partitions.py <batch file> [out.txt]
One UPC prefix per survey (not a bucket scan). Nothing is written to S3 / Bronze."""
import argparse, os, re, sys
from collections import defaultdict
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.common.fs_utils import walk_files

KINDS = ("Roughness_IRI", "Rutting", "Raveling", "Cracking", "Patching")
out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    root = (s.bronze_nsv_backup_root or os.path.join(s.bronze_s3_root, "Source=NSV_Backup")).rstrip("/")
    root = f"{root}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}"
    files = walk_files(root)
    emit(f"=== {upc} {z}/{p}/{c}   objects under backup UPC prefix: {len(files)}")
    if not files:
        emit("  (nothing at all under Source=NSV_Backup for this UPC/cycle)"); emit(); continue
    branches = defaultdict(lambda: defaultdict(int)); lanes = defaultdict(set); other = defaultdict(int)
    for f in files:
        rel = f[len(root) + 1:]
        m = re.search(r"/Lane=([^/]+)/", "/" + rel)
        branch = rel[: rel.find("Lane=")].rstrip("/") if m else "/".join(rel.split("/")[:-1])
        name = rel.rsplit("/", 1)[-1]
        if m:
            lanes[branch].add(m.group(1))
            hit = [k for k in KINDS if k.lower() in name.lower()]
            branches[branch][hit[0] if hit else "other"] += 1
        else:
            other[branch] += 1
    for b in sorted(set(branches) | set(other)):
        if b in branches:
            cnt = ", ".join(f"{k}={branches[b][k]}" for k in KINDS + ("other",) if branches[b].get(k))
            emit(f"  [{b}]  lanes={sorted(lanes[b])}  {cnt}")
        else:
            emit(f"  [{b}]  no Lane= folder, {other[b]} file(s)")
    emit()
if out: out.close()
