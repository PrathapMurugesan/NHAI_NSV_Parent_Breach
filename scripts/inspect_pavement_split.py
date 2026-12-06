"""Read-only: for every project/upload that has several Pavement= branches (Flexible / Rigid / Unknown), compare them.
    python3 scripts/inspect_pavement_split.py batches/multi_stretch_all.txt [out.txt]
Per pair (first lane, Roughness_IRI): rows, rows with a real value, how many chainages both have a value, and how many of those are
equal. 'complementary' = each branch has values where the other is empty; 'duplicate' = the same values in both."""
import argparse, os, re, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings, _branch_inventory
from src.common.fs_utils import list_dir, read_parquet_df

out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")
def last(p): return p.rstrip("/").split("/")[-1]

def load(branch):
    lanes = sorted(last(d) for d in list_dir(branch) if last(d).startswith("Lane="))
    ld = f"{branch}/{lanes[0]}"
    f = next(x for x in sorted(list_dir(ld)) if x.lower().endswith("_roughness_iri.parquet"))
    return read_parquet_df(f"{ld}/{f}"), lanes[0]

for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
    emit(f"\n=== {upc} {z}/{p}/{c}")
    groups = {}
    for br, v in _branch_inventory(s.backup_upc_root).items():
        if not v["defects"]: continue
        m = re.search(r"(year=\d+/month=\d+/day=\d+)/(Project=[^/]+)/Pavement=([^/]+)", br.replace("\\", "/"))
        if m: groups.setdefault((m.group(1), m.group(2)), {})[m.group(3)] = br
    for (d, proj), pav in sorted(groups.items()):
        if len(pav) < 2: continue
        names = sorted(pav)
        try:
            a, lane = load(pav[names[0]]); b, _ = load(pav[names[1]])
            num = [col for col in a.columns if col in b.columns and pd.api.types.is_numeric_dtype(a[col]) and col not in ("Start_Chainage", "End_Chainage")]
            col = next((x for x in num if "iri" in x.lower()), num[0] if num else None)
            ka = a.set_index("Start_Chainage")[col] if col else None
            kb = b.set_index("Start_Chainage")[col] if col else None
            j = pd.concat([ka.rename("a"), kb.rename("b")], axis=1, join="outer")
            both = j.dropna()
            emit(f"  {d} {proj[:70]} {lane}: {names[0]} rows={len(a)} values={int(ka.notna().sum())} | {names[1]} rows={len(b)} values={int(kb.notna().sum())} "
                 f"| col={col} both-have-value={len(both)} equal={int((both.a == both.b).sum())} "
                 f"only-{names[0]}={int((j.a.notna() & j.b.isna()).sum())} only-{names[1]}={int((j.b.notna() & j.a.isna()).sum())}")
        except Exception as e:
            emit(f"  {d} {proj[:70]}: cannot compare ({str(e)[:80]})")
if out: out.close()
