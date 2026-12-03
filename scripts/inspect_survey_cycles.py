"""Read-only (G7): for each UPC in a batch, list every Zone/Phase/Cycle that exists in Bronze (Source=NSV and
Source=NSV_Backup), and say whether the requested Zone/Phase/Cycle is one of them.
    python3 scripts/inspect_survey_cycles.py batches/g7.txt [out.txt]
Only walks Zone=/Phase=/Cycle= directory levels (a few list calls per UPC), no bucket scan. Nothing is written to S3."""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.common.fs_utils import list_dir

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

def kids(p, prefix):
    return sorted(d.rstrip("/").split("=", 1)[1] for d in list_dir(p) if d.rstrip("/").startswith(prefix))

def existing(root, upc):
    """Exact UPC folder matches, plus near-miss spellings (same first 3 tokens, e.g. a '-RCW' suffix) - exact names only,
    because fs_utils.path_exists does a raw prefix match and would report UPC=X-suffix as UPC=X."""
    stem = "_".join(upc.split("_")[:3])
    exact, near = [], []
    for z in kids(root, "Zone="):
        for ph in kids(f"{root}/Zone={z}", "Phase="):
            for c in kids(f"{root}/Zone={z}/Phase={ph}", "Cycle="):
                for u in kids(f"{root}/Zone={z}/Phase={ph}/Cycle={c}", "UPC="):
                    if u == upc:
                        exact.append((z, ph, c))
                    elif u.startswith(stem) or upc.startswith(u):
                        near.append((u, z, ph, c))
    return exact, near

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    nsv = (s.bronze_nsv_root or os.path.join(s.bronze_s3_root, "Source=NSV")).rstrip("/")
    bk = (s.bronze_nsv_backup_root or os.path.join(s.bronze_s3_root, "Source=NSV_Backup")).rstrip("/")
    emit(f"=== {upc}  requested Zone={z} Phase={p} Cycle={c}")
    for name, root in (("Source=NSV", nsv), ("Source=NSV_Backup", bk)):
        f, near = existing(root, upc)
        emit(f"  {name}: " + (", ".join(f"{a}/{b}/{d}" for a, b, d in f) if f else "NOTHING for this exact UPC in any zone/phase/cycle")
             + ("   <-- requested one exists" if (z, p, c) in f else "   <-- requested one MISSING"))
        for u, a, b, d in near:
            emit(f"      similar UPC folder: {u}  at {a}/{b}/{d}")
    emit()
if out: out.close()
