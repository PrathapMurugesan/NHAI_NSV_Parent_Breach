#!/usr/bin/env bash
# Read-only: table count + non-PASS/SKIP DQ rows per survey of a batch file; saves to $OUT and uploads to _batch_logs.
#   bash scripts/dq_check.sh batches/retry_g5.txt g5_check.txt
B="${1:?batch file}"; NAME="${2:-dq_check.txt}"; OUT="/root/$NAME"; : > "$OUT"
R=s3://dhms-new-stgae/DHMS/NSV/Silver
while read -r UPC Z P C _; do
  [[ -z "${UPC:-}" || "$UPC" == \#* ]] && continue; UPC="${UPC//\//_}"
  S="$R/Zone=$Z/Phase=$P/Cycle=$C/UPC=$UPC"
  echo "=== $UPC $Z/$P/$C  silver tables: $(aws s3 ls $S/dlm_kpi_new/ | grep -c parquet)" >> "$OUT"
  aws s3 cp "$S/dlm_logs/dq_report.csv" - 2>/dev/null | grep -v -i ",pass,\|,skip," >> "$OUT"
done < "$B"
cat "$OUT"; aws s3 cp "$OUT" "$R/_batch_logs/$NAME"
