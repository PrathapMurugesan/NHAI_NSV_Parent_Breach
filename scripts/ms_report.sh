#!/usr/bin/env bash
# Read-only: for every line of a multi-stretch batch, show whether a stretch run wrote dlm_logs/stretch_map.csv, when,
# and the rows per stretch + the total rows of the silver tables (so the sum can be compared).
#   bash scripts/ms_report.sh batches/multi_stretch_all.txt
BASE="s3://dhms-new-stgae/DHMS/NSV/Silver"
while read -r upc z p c rest; do
  [ -z "$upc" ] && continue; case "$upc" in \#*) continue;; esac
  root="$BASE/Zone=$z/Phase=$p/Cycle=$c/UPC=$upc"
  when=$(aws s3 ls "$root/dlm_logs/stretch_map.csv" 2>/dev/null | awk '{print $1" "$2}')
  echo "=== $upc $z/$p/$c  stretch_map written: ${when:-NONE (not a stretch run!)}"
  aws s3 cp "$root/dlm_logs/stretch_map.csv" - 2>/dev/null | python3 -c "
import csv,sys
r=list(csv.DictReader(sys.stdin))
for x in r: print('   ',x['stretch'],x['rows'],'|',x['project'][:70])
if r: print('    SUM', sum(int(x['rows']) for x in r), ' (stretches:', len(r), ')')
"
done < "$1"
