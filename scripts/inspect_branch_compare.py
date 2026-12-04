"""Read-only (G6a): compare the backup branches of a UPC that hold defect files - lanes, rows and chainage range of the
first lane's Roughness_IRI / Cracking file - to see whether 'equally complete' branches are duplicates or different sections.
    python3 scripts/inspect_branch_compare.py batches/g6a_cmp.txt [out.txt]
One UPC prefix per line; reads at most 2 small parquet files per branch. Nothing is written to S3."""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings, _branch_inventory
from src.common.fs_utils import list_dir, read_parquet_df

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

def short(b, upc):
    return b[b.find("UPC=" + upc):] if ("UPC=" + upc) in b else b

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    root = (s.bronze_nsv_backup_root or os.path.join(s.bronze_s3_root, "Source=NSV_Backup")).rstrip("/")
    root = f"{root}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}"
    emit(f"=== {upc} {z}/{p}/{c}")
    inv = _branch_inventory(root)
    for b, v in sorted(inv.items(), key=lambda kv: kv[1]["date"], reverse=True):
        if not v["defects"]:
            emit(f"  [{short(b, upc)}]  date={v['date']}  (no defect files, patching={v['patching']})"); continue
        lanes = sorted(d.rstrip("/").split("Lane=")[1] for d in list_dir(b) if d.rstrip("/").split("/")[-1].startswith("Lane="))
        emit(f"  [{short(b, upc)}]  date={v['date']}  lanes={lanes}  kinds={len(v['defects'])}")
        if not lanes: continue
        lp = f"{b}/Lane={lanes[0]}"
        for f in sorted(list_dir(lp)):
            if f.lower().endswith(("_roughness_iri.parquet", "_cracking.parquet")):
                try:
                    df = read_parquet_df(f"{lp}/{f}")
                    cc = [x for x in df.columns if "chainage" in str(x).lower()]
                    rng = ""
                    if cc:
                        import pandas as pd
                        col = pd.to_numeric(df[cc[0]], errors="coerce")
                        rng = f"{cc[0]} {col.min():.0f}..{col.max():.0f}"
                    emit(f"      Lane={lanes[0]}/...{f[-24:]}  rows={len(df)}  {rng}")
                except Exception as e:
                    emit(f"      Lane={lanes[0]}/{f}  READ ERROR {e}")
    emit()
if out: out.close()
