"""Read-only: print the column names of every *_Cracking.parquet of the given surveys (G5: KeyError 'Cracking').

Uses the pipeline's own path resolution (same Bronze/Backup folders as main.py), so no bucket scan.
    python3 scripts/inspect_cracking_headers.py batches/retry_g5.txt [out.txt]
Nothing is changed or written to the Silver/Bronze folders. If out.txt is given, the report is also saved there.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import PipelineSettings  # noqa: E402
from src.ingestion.backup_loader import discover_lane_folders  # noqa: E402
from src.common.fs_utils import list_dir, read_parquet_df  # noqa: E402

# what bronze_loader.py renames to 'Cracking' today
KNOWN = {"Percent_Area", "Cracking"}


def main() -> int:
    batch = sys.argv[1]
    out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None

    def emit(s=""):
        print(s)
        if out:
            out.write(s + "\n")

    for line in open(batch):
        t = line.split()
        if len(t) < 4 or t[0].startswith("#"):
            continue
        upc, zone, phase, cycle = t[0].replace("/", "_"), t[1], t[2], t[3]
        ns = argparse.Namespace(zone=zone, phase=phase, cycle=cycle, upc=upc, data_root=None)
        s = PipelineSettings.from_cli(ns)
        emit(f"=== {upc} zone {zone} phase {phase} cycle {cycle}")
        emit(f"backup_base: {s.backup_base_dir}")
        lanes = discover_lane_folders(s.backup_base_dir)
        emit(f"lanes: {lanes}")
        found = False
        for lane in lanes:
            lp = f"{s.backup_base_dir}/Lane={lane}"
            for f in sorted(list_dir(lp)):
                if f.endswith(".parquet") and "_cracking.parquet" in f.lower():
                    found = True
                    try:
                        df = read_parquet_df(f"{lp}/{f}")
                        cols = list(df.columns)
                        ok = "yes" if KNOWN & set(cols) else "NO  <-- no Percent_Area/Cracking"
                        emit(f"  Lane={lane}/{f}  rows={len(df)}  has_cracking_col={ok}")
                        emit(f"    columns: {cols}")
                    except Exception as e:
                        emit(f"  Lane={lane}/{f}  READ ERROR {e}")
        if not found:
            emit("  no *_Cracking.parquet found (name differs? listing lane folder files:)")
            for lane in lanes[:2]:
                emit(f"    Lane={lane}: {sorted(list_dir(f'{s.backup_base_dir}/Lane={lane}'))}")
        emit()
    if out:
        out.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
