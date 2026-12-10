#!/usr/bin/env python3
"""
Load the first complete Silver surveys into the local ClickHouse.

Run this on the ClickHouse EC2, after silver_18_tables.sql:

    python3 scripts/load_silver_sample.py --limit 10
    python3 scripts/load_silver_sample.py --limit 10 --list-only

A survey is one Zone/Phase/Cycle/UPC folder that contains all 18 parquet
files. Each file is inserted with one INSERT SELECT from s3(). zone, phase,
cycle and upc_code are taken from the folder path. After each file the
parquet row count must equal the ClickHouse count for that survey.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

TABLES = [
    "geometry_child",
    "geometry_parent",
    "master_chainage",
    "master_cracking_1000m_lane",
    "master_cracking_10m",
    "master_cracking_as_per_ca",
    "master_pothole",
    "master_ravelling_1000m_lane",
    "master_ravelling_10m",
    "master_ravelling",
    "master_roughness_1000m_lane",
    "master_roughness_as_per_ca",
    "master_roughness_child_10m",
    "master_roughness_parent",
    "master_rutting_1000m_lane",
    "master_rutting_as_per_ca",
    "master_rutting_child_10m",
    "master_rutting_parent",
]
PATH_COLUMNS = ("zone", "phase", "cycle", "upc_code")
ROOT = Path(__file__).resolve().parents[1]


def sql_str(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"


def ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def split_s3(url: str):
    rest = url[5:] if url.startswith("s3://") else url
    bucket, _, key = rest.partition("/")
    return bucket, key.strip("/")


def run(cmd, sql=None):
    result = subprocess.run(
        cmd,
        input=sql,
        text=True,
        capture_output=True,
    )
    if result.returncode != 0:
        raise RuntimeError(
            "$ " + " ".join(cmd) + "\n" + (result.stderr or result.stdout or "command failed")
        )
    return result.stdout


def aws_json(args, region):
    raw = run(["aws", "s3api", *args, "--region", region, "--output", "json"])
    return json.loads(raw or "{}")


def child_names(bucket, prefix, label, region):
    prefix = prefix.strip("/") + "/"
    token = None
    names = []
    head = label + "="
    while True:
        args = ["list-objects-v2", "--bucket", bucket, "--prefix", prefix, "--delimiter", "/"]
        if token:
            args += ["--continuation-token", token]
        page = aws_json(args, region)
        for item in page.get("CommonPrefixes", []):
            folder = item["Prefix"].rstrip("/").split("/")[-1]
            if folder.startswith(head):
                names.append(folder[len(head):])
        if not page.get("IsTruncated"):
            return sorted(names)
        token = page.get("NextContinuationToken")


def parquet_names(bucket, prefix, region):
    prefix = prefix.strip("/") + "/"
    token = None
    names = []
    while True:
        args = ["list-objects-v2", "--bucket", bucket, "--prefix", prefix]
        if token:
            args += ["--continuation-token", token]
        page = aws_json(args, region)
        for item in page.get("Contents", []):
            name = item["Key"].rsplit("/", 1)[-1]
            if name.endswith(".parquet"):
                names.append(name[:-8])
        if not page.get("IsTruncated"):
            return set(names)
        token = page.get("NextContinuationToken")


def discover(bucket, root, region, limit):
    chosen = []
    for zone in child_names(bucket, root, "Zone", region):
        zone_prefix = f"{root}/Zone={zone}"
        for phase in child_names(bucket, zone_prefix, "Phase", region):
            phase_prefix = f"{zone_prefix}/Phase={phase}"
            for cycle in child_names(bucket, phase_prefix, "Cycle", region):
                cycle_prefix = f"{phase_prefix}/Cycle={cycle}"
                for upc in child_names(bucket, cycle_prefix, "UPC", region):
                    folder = f"{cycle_prefix}/UPC={upc}/dlm_kpi_new"
                    found = parquet_names(bucket, folder, region)
                    if set(TABLES) <= found:
                        chosen.append({
                            "zone": zone,
                            "phase": phase,
                            "cycle": cycle,
                            "upc": upc,
                            "prefix": folder,
                        })
                        print(f"selected {len(chosen)}: Zone={zone} Phase={phase} Cycle={cycle} UPC={upc}", flush=True)
                        if len(chosen) >= limit:
                            return chosen
    return chosen


CONTAINER = ""


def clickhouse_container() -> str:
    global CONTAINER
    if CONTAINER:
        return CONTAINER
    raw = run(["docker", "ps", "--format", "{{.Names}}\t{{.Image}}"])
    for line in raw.splitlines():
        name, _, image = line.partition("\t")
        if "clickhouse" in name.lower() or "clickhouse" in image.lower():
            CONTAINER = name
            print(f"Using Docker container: {name}", flush=True)
            return name
    raise SystemExit("ClickHouse is running, but no clickhouse container was found.")


class ClickHouse:
    def __init__(self):
        self.allow_server_credentials = False
        probe = "SELECT 1 SETTINGS s3_allow_server_credentials_in_user_queries = 1"
        try:
            self.query(probe)
            self.allow_server_credentials = True
        except RuntimeError as exc:
            if "s3_allow_server_credentials_in_user_queries" not in str(exc):
                raise

    def command(self):
        if shutil.which("clickhouse-client"):
            binary = ["clickhouse-client"]
        elif shutil.which("clickhouse"):
            binary = ["clickhouse", "client"]
        else:
            binary = ["docker", "exec", "-i", clickhouse_container(), "clickhouse-client"]
        return [
            *binary,
            "--user", "default",
            "--database", "silver",
            "--receive_timeout", "600",
            "--send_timeout", "600",
        ]

    def query(self, sql):
        return run(self.command(), sql)

    def s3_sql(self, sql):
        settings = [
            "input_format_parquet_skip_columns_with_unsupported_types_in_schema_inference = 1",
        ]
        if self.allow_server_credentials:
            settings.append("s3_allow_server_credentials_in_user_queries = 1")
        return sql.rstrip().rstrip(";") + "\nSETTINGS " + ", ".join(settings)

    def read(self, sql):
        statement = sql.rstrip().rstrip(";") + "\nFORMAT TSV"
        return self.query(self.s3_sql(statement)).strip()


def s3_url(bucket, region, key):
    return f"https://{bucket}.s3.{region}.amazonaws.com/{quote(key, safe='/')}"


def table_columns(ch, table):
    raw = ch.read(
        "SELECT name, type FROM system.columns "
        f"WHERE database = 'silver' AND table = {sql_str(table)} ORDER BY position"
    )
    columns = []
    types = {}
    for line in raw.splitlines():
        if not line:
            continue
        name, typ = line.split("\t", 1)
        columns.append(name)
        types[name] = typ
    return columns, types


def parquet_columns(ch, url):
    raw = ch.read(f"DESCRIBE TABLE s3({sql_str(url)}, 'Parquet')")
    return [line.split("\t", 1)[0] for line in raw.splitlines() if line]


def null_only_columns(table, columns, types, file_cols):
    """Parquet stores an all-null column as type 'null'. ClickHouse 24.8 cannot read that type, so those values are inserted as NULL."""
    missing = []
    for name in columns:
        if name in file_cols or name in PATH_COLUMNS:
            continue
        if not types[name].startswith("Nullable("):
            raise RuntimeError(
                f"{table}.{name} is missing from the parquet file and is not nullable"
            )
        missing.append(name)
    extra = [name for name in file_cols if name not in columns]
    if extra:
        raise RuntimeError(f"{table} has parquet columns that are not in ClickHouse: {extra}")
    return missing


def select_list(columns, types, survey, file_cols):
    values = {
        "zone": survey["zone"],
        "phase": survey["phase"],
        "cycle": survey["cycle"],
        "upc_code": survey["upc"],
    }
    parts = []
    for name in columns:
        if name in values:
            parts.append(f"{sql_str(values[name])} AS {ident(name)}")
        elif name not in file_cols:
            parts.append(f"CAST(NULL AS {types[name]}) AS {ident(name)}")
        else:
            parts.append(ident(name))
    return ", ".join(parts)


def survey_where(survey):
    return " AND ".join(
        f"{ident(name)} = {sql_str(survey[key_name])}"
        for name, key_name in (("zone", "zone"), ("phase", "phase"), ("cycle", "cycle"), ("upc_code", "upc"))
    )


def load_one(ch, bucket, region, survey, table):
    key = f"{survey['prefix']}/{table}.parquet"
    url = s3_url(bucket, region, key)
    columns, types = table_columns(ch, table)
    if not columns:
        raise RuntimeError(f"silver.{table} does not exist. Run silver_18_tables.sql first.")
    file_cols = parquet_columns(ch, url)
    null_columns = null_only_columns(table, columns, types, file_cols)
    source_count = int(ch.read(f"SELECT count() FROM s3({sql_str(url)}, 'Parquet')"))
    where = survey_where(survey)
    ch.query(
        f"DELETE FROM silver.{ident(table)} WHERE {where} SETTINGS mutations_sync = 1"
    )
    insert = (
        f"INSERT INTO silver.{ident(table)} ({', '.join(ident(c) for c in columns)}) "
        f"SELECT {select_list(columns, types, survey, file_cols)} "
        f"FROM s3({sql_str(url)}, 'Parquet')"
    )
    ch.query(ch.s3_sql(insert))
    loaded = int(ch.read(f"SELECT count() FROM silver.{ident(table)} WHERE {where}"))
    if loaded != source_count:
        raise RuntimeError(f"{table} row mismatch parquet={source_count} clickhouse={loaded}")
    return source_count, loaded, null_columns


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver-root", default=os.environ.get("SILVER_S3_ROOT", "s3://dhms-new-stgae/DHMS/NSV/Silver"))
    parser.add_argument("--region", default=os.environ.get("AWS_REGION", "ap-south-1"))
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--list-only", action="store_true")
    args = parser.parse_args()

    bucket, root = split_s3(args.silver_root.rstrip("/"))
    surveys = discover(bucket, root, args.region, args.limit)
    if len(surveys) < args.limit:
        raise SystemExit(f"Found {len(surveys)} complete surveys, wanted {args.limit}.")
    if args.list_only:
        return

    ch = ClickHouse()
    present = set(ch.read("SELECT name FROM system.tables WHERE database = 'silver'").split())
    missing = [name for name in TABLES if name not in present]
    if missing:
        raise SystemExit("Create the tables first. Missing: " + ", ".join(missing))

    log_dir = ROOT / "logs"
    log_dir.mkdir(exist_ok=True)
    log_path = log_dir / f"silver_clickhouse_sample_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
    lines = []
    for survey in surveys:
        for table in TABLES:
            source_count, loaded, null_columns = load_one(ch, bucket, args.region, survey, table)
            line = (
                f"PASS {survey['zone']} {survey['phase']} {survey['cycle']} {survey['upc']} "
                f"{table} parquet={source_count} clickhouse={loaded}"
            )
            if null_columns:
                line += " null_columns=" + ",".join(null_columns)
            print(line, flush=True)
            lines.append(line)
    log_path.write_text("\n".join(lines) + "\n")
    print(f"Report: {log_path}")
    print(f"Loaded {len(surveys)} surveys, {len(lines)} files, all row counts matched.")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, subprocess.CalledProcessError) as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
