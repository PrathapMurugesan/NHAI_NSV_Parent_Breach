#!/usr/bin/env python3
"""
Read the Silver run log of surveys whose tables did not all get built.

Does not use batch files. For each Zone/Phase/Cycle/UPC it reads:

    dlm_kpi_new/*.parquet          which tables are actually there
    dlm_logs/run_summary.csv       latest status, table count, DQ, error
    dlm_logs/run_<time>.log        the error / traceback from that run
    dlm_logs/dq_report.csv         FAILED checks

Usage (from the repo root, on the EC2 that can read the bucket):

    python3 scripts/read_survey_issues.py
"""

import argparse
import csv
import io
import os
import sys
from datetime import datetime
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from config.settings import parse_env_file  # noqa: E402

NOT_FOUND = {"404", "NoSuchKey", "NotFound"}

# zone, phase, cycle, upc. Slashes are normalised. A cell may hold several UPCs.
SURVEYS = """
C 1 1 N_02008_17001_MP
C 1 1 N_02008_19001_MP
C 1 1 N_02008_20001_MP
E 1 2 N_02026_01004_AS
E 1 2 N_02026_05005_AS
E 1 1 N_02004_02001_WB
C 1 2 N_08007_01003_MH
C 1 2 N_04014_01001_MH
E 1 1 N_02005_09002_UP
E 1 1 N_06019_02002_UP
D 1 1 N/02010/04007/AP;N/02010/04006/AP;N/02010/04005/AP
""".strip()


def load_settings(env_file: str) -> dict:
    file_env = parse_env_file(env_file) if os.path.exists(env_file) else {}
    silver = os.environ.get("SILVER_S3_ROOT") or file_env.get("SILVER_S3_ROOT") or "s3://dhms-new-stgae/DHMS/NSV/Silver"
    region = os.environ.get("AWS_REGION") or file_env.get("AWS_REGION") or "ap-south-1"
    return {"silver": silver.rstrip("/"), "region": region}


def split_s3(url: str):
    rest = url[5:]
    bucket, _, key = rest.partition("/")
    return bucket, key.strip("/")


def jobs():
    rows = []
    for line in SURVEYS.splitlines():
        zone, phase, cycle, raw = line.split()
        for upc in raw.split(";"):
            rows.append((zone, phase, cycle, upc.strip().replace("/", "_")))
    return rows


def is_missing(exc: ClientError) -> bool:
    code = exc.response.get("Error", {}).get("Code", "")
    status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in NOT_FOUND or status == 404


def get_text(client, bucket, key):
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as exc:
        if is_missing(exc):
            return None
        raise
    return body.decode("utf-8", errors="replace")


def list_keys(client, bucket, prefix):
    keys = []
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        page = client.list_objects_v2(**kwargs)
        keys.extend(item["Key"] for item in page.get("Contents", []))
        if not page.get("IsTruncated"):
            return keys
        token = page.get("NextContinuationToken")


def latest_summary(text):
    if not text:
        return None
    rows = list(csv.DictReader(io.StringIO(text)))
    return rows[-1] if rows else {}


def issue_from_log(text: str) -> str:
    if not text:
        return "(no run log)"
    lines = text.splitlines()
    start = None
    for i, line in enumerate(lines):
        if line.startswith("Traceback (most recent call last):"):
            start = i
    if start is not None:
        return "\n".join(lines[start:])
    picked = [
        line for line in lines
        if any(word in line for word in ("ERROR", "Error", "Exception", "WARNING", "empty", "skipping", "missing"))
    ]
    if picked:
        return "\n".join(picked[-40:])
    return "\n".join(lines[-30:])


def dq_failures(text: str) -> str:
    if not text:
        return "(no dq_report.csv)"
    rows = list(csv.DictReader(io.StringIO(text)))
    if not rows:
        return "(dq report empty)"
    failed = [row for row in rows if str(row.get("status") or "").upper() == "FAIL"]
    if not failed:
        return "(no FAIL rows)"
    lines = []
    for row in failed:
        lines.append(
            f"{row.get('section', '')} | {row.get('check', '')} | scope={row.get('scope', '')} "
            f"| failed={row.get('failed', '')} | {row.get('detail', '')}"
        )
    return "\n".join(lines)


def report_one(client, bucket, root, zone, phase, cycle, upc) -> str:
    base = f"{root}/Zone={zone}/Phase={phase}/Cycle={cycle}/UPC={upc}"
    parquet_names = sorted(
        key.rsplit("/", 1)[-1]
        for key in list_keys(client, bucket, f"{base}/dlm_kpi_new/")
        if key.endswith(".parquet")
    )
    summary = latest_summary(get_text(client, bucket, f"{base}/dlm_logs/run_summary.csv"))
    log_name = (summary or {}).get("log_file") or ""
    log_text = get_text(client, bucket, f"{base}/dlm_logs/{log_name}") if log_name else None
    if log_text is None:
        run_logs = sorted(key for key in list_keys(client, bucket, f"{base}/dlm_logs/") if key.endswith(".log"))
        if run_logs:
            log_name = run_logs[-1].rsplit("/", 1)[-1]
            log_text = get_text(client, bucket, run_logs[-1])
    dq_text = get_text(client, bucket, f"{base}/dlm_logs/dq_report.csv")

    parts = [
        "=" * 78,
        f"Zone={zone}  Phase={phase}  Cycle={cycle}  UPC={upc}",
        f"parquet_count={len(parquet_names)}",
        "parquets: " + (", ".join(parquet_names) if parquet_names else "(none)"),
    ]
    if summary is None:
        parts.append("run_summary: MISSING")
    else:
        parts.append(
            "run_summary: status={status} tables={tables} dq_fail={dq_fail} dq_warn={dq_warn} "
            "finished={finished} error={error}".format(
                status=summary.get("status", ""),
                tables=summary.get("tables", ""),
                dq_fail=summary.get("dq_fail", ""),
                dq_warn=summary.get("dq_warn", ""),
                finished=summary.get("finished", ""),
                error=(summary.get("error") or "").replace("\n", " "),
            )
        )
    parts.append(f"log_file: {log_name or '(none)'}")
    parts.append("--- issue ---")
    parts.append(issue_from_log(log_text))
    parts.append("--- dq FAIL ---")
    parts.append(dq_failures(dq_text))
    return "\n".join(parts)


def main():
    parser = argparse.ArgumentParser(description="Print the Silver log issue for the incomplete surveys.")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--out", default="")
    args = parser.parse_args()

    os.chdir(ROOT)
    settings = load_settings(args.env_file)
    bucket, prefix = split_s3(settings["silver"])
    client = boto3.client(
        "s3",
        region_name=settings["region"],
        config=Config(retries={"max_attempts": 8, "mode": "standard"}),
    )
    blocks = []
    for zone, phase, cycle, upc in jobs():
        print(f"Reading {zone} {phase} {cycle} {upc}", flush=True)
        try:
            blocks.append(report_one(client, bucket, prefix, zone, phase, cycle, upc))
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "ClientError")
            blocks.append(f"Zone={zone} Phase={phase} Cycle={cycle} UPC={upc}\nCHECK ERROR {code}")
    text = "\n\n".join(blocks) + "\n"
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out = Path(args.out) if args.out else Path("logs") / f"incomplete_survey_issues_{stamp}.txt"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8")
    print(flush=True)
    print(text, flush=True)
    print(f"Report: {out.resolve()}", flush=True)


if __name__ == "__main__":
    main()
