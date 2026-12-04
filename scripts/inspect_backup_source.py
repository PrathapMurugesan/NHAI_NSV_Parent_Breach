"""Read-only: what the lane 'backup' Excel sheets in the RAW download look like, versus what Silver expects in Source=NSV_Backup.
    python3 scripts/inspect_backup_source.py "<ref UPC Z P C>" batches/g6_raw.txt [out.txt] [max_files_per_upc=3] [max_mb=80]
  1) TARGET: a survey that already works (the ref UPC): each Source=NSV_Backup lane parquet file name, rows, ALL columns, first row.
  2) SOURCE: for each UPC in the batch: the raw backup/ Excel files (name, MB), then for up to N files (smallest first, one per
     distinct file-name pattern) the first 6 rows of every sheet, so the header layout can be seen.
Nothing is written to S3."""
import argparse, os, re, sys, tempfile
import boto3
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import PipelineSettings
from src.common.fs_utils import walk_files, read_parquet_df

RAW = ("s3://nhai-dhms-uat/nsv-dowloads-raw//unity-catalog/7474657023733156/__unitystorage/catalogs/"
       "55f24056-457d-4fa3-8b3e-37e087c38424/volumes/6fb3a2ad-d441-4118-84d9-c5b01fe405db/")
bucket, _, prefix = RAW[len("s3://"):].partition("/")
s3 = boto3.client("s3", region_name="ap-south-1")
out = open(sys.argv[3], "w", encoding="utf-8") if len(sys.argv) > 3 else None
nfiles = int(sys.argv[4]) if len(sys.argv) > 4 else 3
max_mb = float(sys.argv[5]) if len(sys.argv) > 5 else 80
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

# ---------- 1) target ----------
ref = sys.argv[1].split()
upc, z, p, c = ref[0], ref[1], ref[2], ref[3]
s = PipelineSettings.from_cli(argparse.Namespace(zone=z, phase=p, cycle=c, upc=upc, data_root=None))
root = s.bronze_nsv_backup_root or os.path.join(s.bronze_s3_root, "Source=NSV_Backup")
base = f"{root.rstrip('/')}/Zone={z}/Phase={p}/Cycle={c}/UPC={upc}"
emit(f"##### TARGET (works today): {upc} {z}/{p}/{c}")
seen = set()
for f in sorted(walk_files(base)):
    if not f.endswith(".parquet"): continue
    rel = f[len(base) + 1:]
    kind = re.sub(r"^.*/", "", rel)
    lane = (re.search(r"Lane=([^/]+)", rel) or [None, "?"])[1]
    key = (lane, re.sub(r"\d{4,}", "#", kind)[-40:])
    if key in seen: continue
    seen.add(key)
    try:
        df = read_parquet_df(f)
        emit(f"  {rel[-90:]}  rows={len(df)}")
        emit(f"     cols={list(df.columns)}")
        emit(f"     row0={ {k: str(v)[:20] for k, v in df.iloc[0].to_dict().items()} if len(df) else '-' }")
    except Exception as e:
        emit(f"  {rel[-90:]} unreadable: {e}")
    if len(seen) >= 10: break

# ---------- 2) source ----------
def keys(pfx):
    res = []
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=pfx):
        res += [(o["Key"], o["Size"]) for o in pg.get("Contents", []) if not o["Key"].endswith("/")]
    return res
def dirs(pfx):
    names = []
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=pfx, Delimiter="/"):
        names += [x["Prefix"][len(pfx):].rstrip("/") for x in pg.get("CommonPrefixes", [])]
    return names
def key_(t): return re.sub(r"[/_\-\s]+", "-", t.strip()).upper()

import openpyxl
for line in open(sys.argv[2]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    u, zz, pp, cc = t[0].replace("/", "_"), t[1], t[2], t[3]
    zd = next((d for d in dirs(prefix) if re.fullmatch(rf"zone[\s_\-]*{zz}", d, re.I)), None)
    pd_ = next((d for d in dirs(f"{prefix}{zd}/") if re.fullmatch(rf"phase[\s_\-]*{pp}", d, re.I)), None) if zd else None
    cd = next((d for d in dirs(f"{prefix}{zd}/{pd_}/") if re.fullmatch(rf"cycle[\s_\-]*{cc}", d, re.I)), None) if pd_ else None
    ud = next((d for d in dirs(f"{prefix}{zd}/{pd_}/{cd}/") if key_(d) == key_(u)), None) if cd else None
    emit(f"\n##### SOURCE {u} {zz}/{pp}/{cc}  raw folder: {ud}")
    if not ud: continue
    up = f"{prefix}{zd}/{pd_}/{cd}/{ud}/"
    bk = [(k, sz) for k, sz in keys(up + "backup/") if k.lower().endswith((".xlsx", ".xlsm", ".csv", ".parquet")) and "~$" not in k]
    if not bk: bk = [(k, sz) for k, sz in keys(up) if "/backup" in k.lower() and k.lower().endswith((".xlsx", ".xlsm", ".csv"))]
    emit(f"  backup files: {len(bk)}")
    for k, sz in bk[:40]: emit(f"    {k[len(up):][-120:]}  [{sz / 1048576:.1f} MB]")
    picked, pats = [], set()
    for k, sz in sorted(bk, key=lambda x: x[1]):
        pat = re.sub(r"[Ll]\d|[Rr]\d|\d+", "#", os.path.basename(k))
        if pat in pats or sz / 1048576 > max_mb or not k.lower().endswith((".xlsx", ".xlsm")): continue
        pats.add(pat); picked.append((k, sz))
        if len(picked) >= nfiles: break
    for k, sz in picked:
        emit(f"  -- peek {k[len(up):][-100:]}")
        try:
            with tempfile.NamedTemporaryFile(suffix=".xlsx") as tf:
                s3.download_file(bucket, k, tf.name)
                wb = openpyxl.load_workbook(tf.name, read_only=True, data_only=True)
                for ws in wb.worksheets[:6]:
                    rows = []
                    for i, r in enumerate(ws.iter_rows(values_only=True)):
                        rows.append([str(v)[:22] for v in r if v not in (None, "")][:16])
                        if i >= 5: break
                    emit(f"     sheet '{ws.title}' dims={ws.calculate_dimension()}")
                    for r in rows: emit("        " + " | ".join(r))
                wb.close()
        except Exception as e:
            emit(f"     cannot read: {e}")
if out: out.close()
