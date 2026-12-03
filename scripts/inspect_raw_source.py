"""Read-only: for each UPC, what the RAW download (the Excel files Bronze is built from) really contains.
    python3 scripts/inspect_raw_source.py batches/not_solved_all.txt [out.txt] [raw_s3_root]
Batch lines: "UPC ZONE PHASE CYCLE". Raw root default = the nsv-dowloads-raw unity-catalog volume (keep the '//').
Per UPC:
  - every raw location where the UPC (or the same N-xxxxx-xxxxx base, e.g. '-RCW' variants) exists, any zone/phase/cycle
  - at the listed zone/phase/cycle: the files per Deliverable folder
  - for every D2 / D4 workbook: ALL sheet names, flagging pothole sheets with their row count
Excel files are downloaded to a temp file only to read sheet names / row counts. Nothing is written to S3."""
import os, re, sys, tempfile
import boto3

RAW = ("s3://nhai-dhms-uat/nsv-dowloads-raw//unity-catalog/7474657023733156/__unitystorage/catalogs/"
       "55f24056-457d-4fa3-8b3e-37e087c38424/volumes/6fb3a2ad-d441-4118-84d9-c5b01fe405db/")
raw = sys.argv[3] if len(sys.argv) > 3 else RAW
bucket, _, prefix = raw[len("s3://"):].partition("/")
s3 = boto3.client("s3", region_name="ap-south-1")
out = open(sys.argv[2], "w", encoding="utf-8") if len(sys.argv) > 2 else None
def emit(s=""):
    print(s)
    if out: out.write(s + "\n")

ZONE = re.compile(r"^zone[\s_\-]*([A-Za-z])$", re.I)
PHASE = re.compile(r"^phase[\s_\-]*(\d+)$", re.I)
CYCLE = re.compile(r"^cycle[\s_\-]*(\d+)$", re.I)
def key(t): return re.sub(r"[/_\-\s]+", "-", t.strip()).upper()
def base(k): return "-".join(k.split("-")[:3])

def dirs(p):
    names = []
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=p, Delimiter="/"):
        names += [x["Prefix"][len(p):].rstrip("/") for x in pg.get("CommonPrefixes", [])]
    return sorted(n for n in names if n)
def objs(p):
    res = []
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=p):
        res += [(o["Key"], o["Size"]) for o in pg.get("Contents", []) if not o["Key"].endswith("/")]
    return res

# index of every UPC folder in the raw download (directories only)
idx = []   # (zone, phase, cycle, upc_dir, prefix)
for z in dirs(prefix):
    mz = ZONE.match(z)
    if not mz: continue
    for p in dirs(f"{prefix}{z}/"):
        mp = PHASE.match(p)
        if not mp: continue
        for c in dirs(f"{prefix}{z}/{p}/"):
            mc = CYCLE.match(c)
            if not mc: continue
            for u in dirs(f"{prefix}{z}/{p}/{c}/"):
                idx.append((mz.group(1).upper(), mp.group(1), mc.group(1), u, f"{prefix}{z}/{p}/{c}/{u}/"))
emit(f"raw index: {len(idx)} UPC folders under s3://{bucket}/{prefix}")

def sheets(k, size):
    if not k.lower().endswith((".xlsx", ".xlsm")): return None
    import openpyxl
    with tempfile.NamedTemporaryFile(suffix=".xlsx") as t:
        s3.download_file(bucket, k, t.name)
        wb = openpyxl.load_workbook(t.name, read_only=True, data_only=True)
        res = []
        for ws in wb.worksheets:
            n = None
            peek = None
            if "pothole" in ws.title.lower():
                rws = [r for r in ws.iter_rows(values_only=True) if any(v not in (None, "") for v in r)]
                n = len(rws)
                if n <= 6:
                    peek = [[str(v)[:18] for v in r if v not in (None, "")][:12] for r in rws]
            res.append((ws.title, n, peek))
        wb.close()
        return res

table = []
for line in open(sys.argv[1]):
    t = line.split()
    if len(t) < 4 or t[0].startswith("#"): continue
    upc, z, p, c = t[0].replace("/", "_"), t[1], t[2], t[3]
    k = key(upc)
    exact = [i for i in idx if key(i[3]) == k]
    similar = [i for i in idx if key(i[3]) != k and base(key(i[3])) == base(k)]
    emit(f"=== {upc} {z}/{p}/{c}")
    emit("  raw locations (exact): " + (", ".join(f"{i[0]}/{i[1]}/{i[2]}" for i in exact) or "NONE"))
    if similar:
        emit("  raw locations (same base, other suffix): " + ", ".join(f"{i[3]}@{i[0]}/{i[1]}/{i[2]}" for i in similar))
    here = [i for i in exact + similar if (i[0], i[1], i[2]) == (z, p, c)]
    if not here:
        verdict = "NOT IN RAW at listed cycle" + (" (exists at other cycle)" if exact or similar else " (not in raw at all)")
        emit("  listed cycle: NOT PRESENT in raw"); table.append((upc, z, p, c, verdict)); emit(); continue
    pot = []
    for i in here:
        files = objs(i[4])
        emit(f"  listed cycle folder: {i[3]}  ({len(files)} files)")
        for kk, sz in files:
            rel = kk[len(i[4]):]
            low = rel.lower()
            if low.endswith("/"): continue
            line2 = f"    {rel}  [{sz // 1024} KB]"
            if ("deliverable - 2" in low or "deliverable - 4" in low or "deliverable-2" in low or "deliverable-4" in low) \
                    and low.endswith((".xlsx", ".xlsm")):
                try:
                    sh = sheets(kk, sz)
                    ps = [(n, r) for n, r, _ in (sh or []) if "pothole" in n.lower()]
                    line2 += "\n       sheets: " + "; ".join(f"{n}" + (f" ({r} rows)" if r is not None else "") for n, r, _ in sh)
                    for n, r, pk in sh:
                        if pk is not None:
                            line2 += f"\n       PEEK '{n}': " + " || ".join(" | ".join(x) for x in pk)
                    pot += [(rel[-50:], n, r) for n, r in ps]
                except Exception as e:
                    line2 += f"  (cannot read: {e})"
            emit(line2)
    verdict = ("RAW HAS POTHOLE SHEET: " + "; ".join(f"{a} / '{b}' {r} rows" for a, b, r in pot)) if pot else "raw folder exists but no pothole sheet in D2/D4 workbooks"
    table.append((upc, z, p, c, verdict)); emit()
emit("##### SUMMARY upc | z/p/c | verdict")
for r in table: emit("SUM " + " | ".join(map(str, r)))
if out: out.close()
