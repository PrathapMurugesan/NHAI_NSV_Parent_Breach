"""Read-only: which stretches Silver finds in a survey and how each backup Project= is paired with its NSV Stretch= folder.
    python3 scripts/inspect_stretches.py batches/ms_test1.txt [out.txt]
Batch lines: "UPC ZONE PHASE CYCLE [STRETCHES]". Prints per stretch: project, Stretch folder + upload date, D1-D4 folders, backup branch,
and the first lane's Roughness_IRI chainage range / rows. Nothing is written to S3."""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.ingestion.stretches import discover_stretches
from src.common.fs_utils import list_dir, read_parquet_df

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    emit(f"=== {upc} {z}/{p}/{c}")
    try:
        sts = discover_stretches(s)
    except Exception as e:
        emit(f"  ERROR: {e}"); continue
    emit(f"  {len(sts)} stretch(es)")
    for st in sts:
        emit(f"  S{st.n}  project: {st.project}")
        emit(f"      stretch folder: {st.stretch_name}   upload {st.nsv_date}   D-folders found: {sorted(st.d_dirs)}")
        emit(f"      backup branch : ...{st.backup_base[-110:]}")
        try:
            lane = sorted(d.rstrip('/').split('/')[-1] for d in list_dir(st.backup_base) if d.rstrip('/').split('/')[-1].startswith('Lane='))
            ld = f"{st.backup_base}/{lane[0]}"
            f = next(x for x in sorted(list_dir(ld)) if x.lower().endswith('_roughness_iri.parquet'))
            df = read_parquet_df(f"{ld}/{f}")
            emit(f"      lanes {[l[5:] for l in lane]}  {lane[0]} roughness rows={len(df)}  Start_Chainage {int(df['Start_Chainage'].min())}..{int(df['Start_Chainage'].max())}")
        except Exception as e:
            emit(f"      (backup lane read failed: {e})")
if out: out.close()
