#!/usr/bin/env python3
"""
List every survey folder that exists in the Silver bucket.

Does not read batch files or the tracker. A survey is one folder:

    {SILVER_S3_ROOT}/Zone=<Z>/Phase=<P>/Cycle=<C>/UPC=<UPC>/
        dlm_kpi_new/<table>.parquet
        dlm_logs/run_summary.csv

The Excel has the parquet count, the latest run status, DQ counts, and the
log error. Filter parquet_count in Excel for 18.

Usage (from the repo root, on the EC2 that can read the bucket):

    python3 scripts/scan_silver_surveys.py
"""

import argparse
import csv
import io
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

import boto3
import pandas as pd
from botocore.config import Config
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from config.settings import parse_env_file  # noqa: E402

NOT_FOUND = {"404", "NoSuchKey", "NotFound"}
SURVEY_COLUMNS = [
    "zone", "phase", "cycle", "upc", "parquet_count", "status",
    "dq_pass", "dq_warn", "dq_fail", "dq_skip", "error", "started", "finished",
]


def load_settings(env_file: str) -> dict:
    file_env = parse_env_file(env_file) if os.path.exists(env_file) else {}
    silver = os.environ.get("SILVER_S3_ROOT") or file_env.get("SILVER_S3_ROOT") or "s3://dhms-new-stgae/DHMS/NSV/Silver"
    region = os.environ.get("AWS_REGION") or file_env.get("AWS_REGION") or "ap-south-1"
    return {"silver": silver.rstrip("/"), "region": region}


def split_s3(url: str):
    rest = url[5:]
    bucket, _, key = rest.partition("/")
    return bucket, key.strip("/")


def is_missing(exc: ClientError) -> bool:
    code = exc.response.get("Error", {}).get("Code", "")
    status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in NOT_FOUND or status == 404


def child_names(client, bucket: str, prefix: str, label: str):
    prefix = prefix.strip("/") + "/"
    token = None
    names = []
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix, "Delimiter": "/"}
        if token:
            kwargs["ContinuationToken"] = token
        page = client.list_objects_v2(**kwargs)
        head = label + "="
        for item in page.get("CommonPrefixes", []):
            folder = item["Prefix"].rstrip("/").split("/")[-1]
            if folder.startswith(head):
                names.append(folder[len(head):])
        if not page.get("IsTruncated"):
            return names
        token = page.get("NextContinuationToken")


def discover(client, bucket: str, prefix: str):
    jobs = []
    root = prefix.strip("/")
    for zone in child_names(client, bucket, root, "Zone"):
        zone_prefix = f"{root}/Zone={zone}"
        for phase in child_names(client, bucket, zone_prefix, "Phase"):
            phase_prefix = f"{zone_prefix}/Phase={phase}"
            for cycle in child_names(client, bucket, phase_prefix, "Cycle"):
                cycle_prefix = f"{phase_prefix}/Cycle={cycle}"
                for upc in child_names(client, bucket, cycle_prefix, "UPC"):
                    jobs.append({"zone": zone, "phase": phase, "cycle": cycle, "upc": upc})
    return jobs


def number_or_blank(raw):
    text = str(raw or "").strip()
    if text == "":
        return ""
    try:
        number = float(text)
    except ValueError:
        return text
    if number.is_integer():
        return int(number)
    return number


def dq_failed(value) -> bool:
    if value == "":
        return False
    try:
        return float(value) > 0
    except (TypeError, ValueError):
        return False


def parquet_count(client, bucket: str, prefix: str) -> int:
    count = 0
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        page = client.list_objects_v2(**kwargs)
        for item in page.get("Contents", []):
            if item["Key"].endswith(".parquet"):
                count += 1
        if not page.get("IsTruncated"):
            return count
        token = page.get("NextContinuationToken")


def read_summary(client, bucket: str, key: str):
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as exc:
        if is_missing(exc):
            return None
        raise
    rows = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig"))))
    return rows[-1] if rows else {}


def inspect(client, bucket: str, root: str, job: dict) -> dict:
    base = f"{root}/Zone={job['zone']}/Phase={job['phase']}/Cycle={job['cycle']}/UPC={job['upc']}"
    row = dict(job)
    try:
        row["parquet_count"] = parquet_count(client, bucket, f"{base}/dlm_kpi_new/")
        summary = read_summary(client, bucket, f"{base}/dlm_logs/run_summary.csv")
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "ClientError")
        row.update({
            "parquet_count": "",
            "status": "CHECK ERROR",
            "dq_pass": "", "dq_warn": "", "dq_fail": "", "dq_skip": "",
            "error": code, "started": "", "finished": "",
        })
        return row
    if summary is None:
        row.update({
            "status": "NO RUN LOG",
            "dq_pass": "", "dq_warn": "", "dq_fail": "", "dq_skip": "",
            "error": "", "started": "", "finished": "",
        })
        return row
    row.update({
        "status": (summary.get("status") or "").strip() or "NO STATUS",
        "dq_pass": number_or_blank(summary.get("dq_pass")),
        "dq_warn": number_or_blank(summary.get("dq_warn")),
        "dq_fail": number_or_blank(summary.get("dq_fail")),
        "dq_skip": number_or_blank(summary.get("dq_skip")),
        "error": (summary.get("error") or "").replace("\n", " ").strip(),
        "started": (summary.get("started") or "").strip(),
        "finished": (summary.get("finished") or "").strip(),
    })
    return row


def sort_key(row):
    def piece(value):
        text = str(value)
        return (0, int(text)) if text.isdigit() else (1, text)

    return (row["zone"], piece(row["phase"]), piece(row["cycle"]), row["upc"])


def summary_rows(surveys, silver: str):
    def count(pred):
        return sum(1 for row in surveys if pred(row))

    unique = {row["upc"] for row in surveys}
    dq_upcs = {row["upc"] for row in surveys if dq_failed(row["dq_fail"])}
    return [
        ("silver_root", silver),
        ("survey_folders", len(surveys)),
        ("parquet_count_18", count(lambda row: row["parquet_count"] == 18)),
        ("parquet_count_not_18", count(lambda row: row["parquet_count"] != 18)),
        ("status_success", count(lambda row: row["status"] == "SUCCESS")),
        ("status_failed", count(lambda row: row["status"] == "FAILED")),
        ("no_run_log", count(lambda row: row["status"] == "NO RUN LOG")),
        ("check_error", count(lambda row: row["status"] == "CHECK ERROR")),
        ("dq_fail_surveys", count(lambda row: dq_failed(row["dq_fail"]))),
        ("unique_upcs", len(unique)),
        ("unique_upcs_with_dq_fail", len(dq_upcs)),
    ]


def write_excel(path: Path, metrics, surveys):
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(surveys, columns=SURVEY_COLUMNS)
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame(metrics, columns=["metric", "value"]).to_excel(writer, sheet_name="Summary", index=False)
        frame.to_excel(writer, sheet_name="Surveys", index=False)
        for name in ("Summary", "Surveys"):
            sheet = writer.sheets[name]
            sheet.auto_filter.ref = sheet.dimensions
            sheet.freeze_panes = "A2"
            for column in sheet.columns:
                letter = column[0].column_letter
                width = min(max(len(str(cell.value or "")) for cell in column) + 2, 80)
                sheet.column_dimensions[letter].width = width


def main():
    parser = argparse.ArgumentParser(description="Scan the Silver bucket and write one Excel of every survey folder.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--silver-root", default="", help="Override SILVER_S3_ROOT")
    parser.add_argument("--workers", type=int, default=20)
    parser.add_argument("--out", default="", help="Excel path. Default: logs/silver_surveys_<time>.xlsx")
    parser.add_argument("--quiet", action="store_true", help="Print only the summary")
    args = parser.parse_args()

    os.chdir(ROOT)
    settings = load_settings(args.env_file)
    if args.silver_root:
        settings["silver"] = args.silver_root.rstrip("/")
    bucket, prefix = split_s3(settings["silver"])
    client = boto3.client(
        "s3",
        region_name=settings["region"],
        config=Config(retries={"max_attempts": 8, "mode": "standard"}),
    )

    print(f"Silver root: {settings['silver']}", flush=True)
    print("Listing survey folders...", flush=True)
    jobs = discover(client, bucket, prefix)
    print(f"Survey folders: {len(jobs)}", flush=True)

    surveys = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(inspect, client, bucket, prefix, job) for job in jobs]
        for done, future in enumerate(as_completed(futures), start=1):
            row = future.result()
            surveys.append(row)
            if not args.quiet:
                print(
                    f"[{done}/{len(jobs)}] {row['zone']} {row['phase']} {row['cycle']} {row['upc']}"
                    f"  parquets={row['parquet_count']}  status={row['status']}  dq_fail={row['dq_fail']}",
                    flush=True,
                )
    surveys.sort(key=sort_key)
    metrics = summary_rows(surveys, settings["silver"])
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out = Path(args.out) if args.out else Path("logs") / f"silver_surveys_{stamp}.xlsx"
    write_excel(out, metrics, surveys)

    print(flush=True)
    print("=" * 60, flush=True)
    for metric, value in metrics:
        print(f"{metric:<28} {value}", flush=True)
    print("=" * 60, flush=True)
    print(f"Excel: {out.resolve()}", flush=True)


if __name__ == "__main__":
    main()
