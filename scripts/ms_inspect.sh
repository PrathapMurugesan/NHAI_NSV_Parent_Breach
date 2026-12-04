#!/bin/bash
# Read-only: how are the stretches of one survey stored in Bronze?  bash scripts/ms_inspect.sh "N_03010_02002_MP C 2 1"
cd /root/NHAI_NSV_Parent_Breach && source venv/bin/activate
printf "%s\n" "${1:-N_03010_02002_MP C 2 1}" > batches/ms_test.txt
python3 scripts/inspect_upc_tree.py batches/ms_test.txt /root/ms_tree.txt 9 > /dev/null 2>&1
python3 scripts/inspect_branch_compare.py batches/ms_test.txt /root/ms_cmp.txt > /dev/null 2>&1
python3 scripts/inspect_backup_partitions.py batches/ms_test.txt /root/ms_part.txt > /dev/null 2>&1
echo "##### BRANCH COMPARE"; cut -c1-230 /root/ms_cmp.txt | head -60
echo "##### TREE"; cut -c1-230 /root/ms_tree.txt | head -90
