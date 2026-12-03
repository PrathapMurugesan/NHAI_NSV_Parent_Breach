"""Read-only (G7): for each UPC in a batch, list every Zone/Phase/Cycle that exists in Bronze (Source=NSV and
Source=NSV_Backup), and say whether the requested Zone/Phase/Cycle is one of them.
    python3 scripts/inspect_survey_cycles.py batches/g7.txt [out.txt]
Only walks Zone=/Phase=/Cycle= directory levels (a few list calls per UPC), no bucket scan. Nothing is written to S3."""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.common.fs_utils import list_dir, path_exists

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

def kids(p, prefix):
    return sorted(d.rstrip("/").split("=", 1)[1] for d in list_dir(p) if d.rstrip("/").startswith(prefix))

def existing(root, upc):
    found = []
    for z in kids(root, "Zone="):
        for ph in kids(f"{root}/Zone={z}", "Phase="):
            for c in kids(f"{root}/Zone={z}/Phase={ph}", "Cycle="):
                if path_exists(f"{root}/Zone={z}/Phase={ph}/Cycle={c}/UPC={upc}"):
                    found.append((z, ph, c))
    return found

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    nsv = (s.bronze_nsv_root or os.path.join(s.bronze_s3_root, "Source=NSV")).rstrip("/")
    bk = (s.bronze_nsv_backup_root or os.path.join(s.bronze_s3_root, "Source=NSV_Backup")).rstrip("/")
    emit(f"=== {upc}  requested Zone={z} Phase={p} Cycle={c}")
    for name, root in (("Source=NSV", nsv), ("Source=NSV_Backup", bk)):
        f = existing(root, upc)
        emit(f"  {name}: " + (", ".join(f"{a}/{b}/{d}" for a, b, d in f) if f else "NOTHING for this UPC in any zone/phase/cycle")
             + ("   <-- requested one exists" if (z, p, c) in f else "   <-- requested one MISSING"))
    emit()
if out: out.close()
