#!/usr/bin/env bash
# Gold (RIS KPI) for a list of surveys, reading the Silver written by main.py (dlm_kpi_new) - NOTHING is pushed to Postgres.
#
#   input : $SILVER_ROOT/Zone=<Z>/Phase=<P>/Cycle=<C>/UPC=<UPC>/dlm_kpi_new/*.parquet
#   output: $GOLD_ROOT/Zone=<Z>/Phase=<P>/Cycle=<C>/UPC=<UPC>/   ris_trends_dw.csv  final_intermediate.csv  ris_view_dw.csv  gold_run.log
#
# The Gold code is not changed. It reads its folders from environment variables, so this script downloads the Silver tables of
# one survey, points INPUT_DIR / OUTPUT_DIR / INTERMEDIATE_PATH / PROJECT_MASTER_PATH at them, runs the Gold run_all.py and
# uploads the output folder (also after a failure, so gold_run.log is in S3).
#
#   bash scripts/run_gold_from_silver.sh batches/retry_g1_g2_g3.txt
# batch file lines: "UPC ZONE PHASE CYCLE" (UPC with / or _ ; # comments allowed)
#
# Settings (environment variables, defaults below):
#   GOLD_DIR        folder of the Gold code that has run_all.py        (default: first run_all.py found under /root)
#   GOLD_ROOT       where the Gold output is saved                     (default s3://dhms-new-stgae/DHMS/NSV/Gold)  <- check it
#   SILVER_ROOT     Silver written by main.py                          (default s3://dhms-new-stgae/DHMS/NSV/Silver)
#   PROJECT_MASTER_S3  project master .xlsx (needed for ris_view)      (default s3://dhms-new-stgae/nsv_extraction_new/master/project_master.xlsx)
#   PYTHON          python of the Gold venv                            (default python3)
set -uo pipefail

BATCH_FILE="${1:?usage: $0 <batch file>}"
REGION="${REGION:-ap-south-1}"
SILVER_ROOT="${SILVER_ROOT:-s3://dhms-new-stgae/DHMS/NSV/Silver}"
GOLD_ROOT="${GOLD_ROOT:-s3://dhms-new-stgae/DHMS/NSV/Gold}"
PROJECT_MASTER_S3="${PROJECT_MASTER_S3-s3://dhms-new-stgae/nsv_extraction_new/master/project_master.xlsx}"
WORK_DIR="${WORK_DIR:-$HOME/nsv_work}"
PYTHON="${PYTHON:-python3}"
GOLD_DIR="${GOLD_DIR:-}"
if [[ -z "$GOLD_DIR" ]]; then
  F="$(find /root /home -maxdepth 6 -path '*gold/run_all.py' -o -maxdepth 6 -path '*NSV*Gold*/run_all.py' 2>/dev/null | head -1)"
  [[ -n "$F" ]] && GOLD_DIR="$(dirname "$F")"
fi
[[ -f "$GOLD_DIR/run_all.py" ]] || { echo "ERROR: Gold code not found. Set GOLD_DIR=<folder with run_all.py> and run again"; exit 2; }
command -v aws >/dev/null || { echo "ERROR: aws CLI not installed"; exit 2; }
[[ -f "$BATCH_FILE" ]] || { echo "ERROR: batch file not found: $BATCH_FILE"; exit 2; }

SILVER_ROOT="${SILVER_ROOT%/}"; GOLD_ROOT="${GOLD_ROOT%/}"
REQUIRED=(master_chainage master_reporting_interval dlm_threshold_mapping
          master_roughness_parent master_roughness_child_100m master_roughness_child_10m
          master_rutting_parent master_rutting_child_100m master_rutting_child_10m
          master_cracking_parent master_cracking_child_100m master_cracking)
SUMMARY="$WORK_DIR/gold_summary_$(date +%Y%m%d_%H%M%S).txt"
mkdir -p "$WORK_DIR"
echo "GOLD from Silver | silver $SILVER_ROOT | output $GOLD_ROOT | code $GOLD_DIR | project master ${PROJECT_MASTER_S3:-<none>}"
echo "(no Postgres push in this script)"

PM_LOCAL=""
if [[ -n "$PROJECT_MASTER_S3" ]]; then
  PM_LOCAL="$WORK_DIR/$(basename "$PROJECT_MASTER_S3")"
  aws s3 cp "$PROJECT_MASTER_S3" "$PM_LOCAL" --region "$REGION" --only-show-errors \
    || { echo "WARNING: project master not downloaded - ris_view will be skipped"; PM_LOCAL=""; }
fi

ok=0; bad=0
while read -r UPC Z P C _; do
  [[ -z "${UPC:-}" || "$UPC" == \#* ]] && continue
  UPC="${UPC//\//_}"
  PART="Zone=${Z}/Phase=${P}/Cycle=${C}/UPC=${UPC}"
  S3_IN="${SILVER_ROOT}/${PART}/dlm_kpi_new/"
  S3_OUT="${GOLD_ROOT}/${PART}/"
  WORK="$WORK_DIR/gold/${PART}"
  echo; echo "=== ${UPC} zone ${Z} phase ${P} cycle ${C}"
  if ! aws s3 ls "$S3_IN" --region "$REGION" >/dev/null 2>&1; then
    echo "  SKIPPED: no Silver at $S3_IN (run Silver first)"; echo "SKIPPED  $UPC $Z $P $C  no silver" >> "$SUMMARY"; bad=$((bad+1)); continue
  fi
  rm -rf "$WORK"; mkdir -p "$WORK/input" "$WORK/output"
  aws s3 sync "$S3_IN" "$WORK/input" --region "$REGION" --only-show-errors --exclude "*" --include "*.parquet" \
    || { echo "  FAILED: download"; echo "FAILED   $UPC $Z $P $C  download" >> "$SUMMARY"; bad=$((bad+1)); continue; }
  need=("${REQUIRED[@]}"); [[ -n "$PM_LOCAL" ]] && need+=(master_pothole master_ravelling_parent)
  miss=(); for t in "${need[@]}"; do [[ -f "$WORK/input/$t.parquet" ]] || miss+=("$t"); done
  if [[ ${#miss[@]} -gt 0 ]]; then
    echo "  SKIPPED: Silver tables missing: ${miss[*]}"
    echo "SKIPPED  $UPC $Z $P $C  missing: ${miss[*]}" >> "$SUMMARY"; bad=$((bad+1)); continue
  fi
  ONLY=(); if [[ -n "$PM_LOCAL" ]]; then
    export PROJECT_MASTER_PATH="$PM_LOCAL" CM_PROJECT_MASTER_PATH="$PM_LOCAL" FILTER_BY_PROJECT_MASTER=true
  else
    export FILTER_BY_PROJECT_MASTER=false; ONLY=(--only ris_trends intermediate)
  fi
  export INPUT_DIR="$WORK/input" OUTPUT_DIR="$WORK/output" INTERMEDIATE_PATH="$WORK/output/final_intermediate.csv" KEEP_UPCS=""
  ( cd "$GOLD_DIR" && "$PYTHON" run_all.py "${ONLY[@]}" ) 2>&1 | tee "$WORK/output/gold_run.log"
  RC=${PIPESTATUS[0]}
  aws s3 sync "$WORK/output/" "$S3_OUT" --region "$REGION" --only-show-errors || echo "  WARNING: upload failed"
  if [[ $RC -eq 0 ]]; then
    echo "  GOLD OK -> $S3_OUT"; echo "OK       $UPC $Z $P $C  $S3_OUT" >> "$SUMMARY"; ok=$((ok+1))
  else
    echo "  GOLD FAILED (exit $RC), log in ${S3_OUT}gold_run.log"; echo "FAILED   $UPC $Z $P $C  exit $RC" >> "$SUMMARY"; bad=$((bad+1))
  fi
done < "$BATCH_FILE"

echo; echo "Gold finished: $ok ok, $bad not ok. Summary: $SUMMARY"; cat "$SUMMARY"
[[ $bad -eq 0 ]]
