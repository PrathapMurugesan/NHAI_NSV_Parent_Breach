#!/usr/bin/env bash
# Check whether each survey folder exists under bronze Source=NSV.
# Looks only at:
#   Source=NSV/Zone=<Z>/Phase=<P>/Cycle=<C>/UPC=<UPC>/
# Does not list or read files inside the UPC folder.
# UPC slashes are turned into underscores (N/01007/04002/DL -> N_01007_04002_DL).

set -u

BUCKET="nhai-dhms-uat"
REGION="ap-south-1"
PREFIX_ROOT="nsv-extracted-bronze-layer//unity-catalog/7474657023733156/__unitystorage/catalogs/55f24056-457d-4fa3-8b3e-37e087c38424/volumes/c64fa424-f253-41fb-88aa-7cc7169eea13/final_bronze_output"

present=0
missing=0

while IFS='|' read -r zone phase_label cycle_label upc_raw; do
  zone="${zone// /}"
  [[ -z "$zone" || "$zone" == \#* ]] && continue

  phase="${phase_label##* }"
  cycle="${cycle_label##* }"
  phase="${phase// /}"
  cycle="${cycle// /}"
  upc="${upc_raw// /}"
  upc="${upc//\//_}"

  prefix="${PREFIX_ROOT}/Source=NSV/Zone=${zone}/Phase=${phase}/Cycle=${cycle}/UPC=${upc}/"

  if ! keycount=$(aws s3api list-objects-v2 \
      --bucket "$BUCKET" \
      --prefix "$prefix" \
      --max-keys 1 \
      --region "$REGION" \
      --query 'KeyCount' \
      --output text 2>&1); then
    echo "AWS_ERROR Zone=${zone} Phase=${phase} Cycle=${cycle} UPC=${upc}"
    echo "$keycount"
    exit 1
  fi

  if [[ "$keycount" == "0" || "$keycount" == "None" || -z "$keycount" ]]; then
    echo "MISSING  Zone=${zone} Phase=${phase} Cycle=${cycle} UPC=${upc}"
    missing=$((missing + 1))
  else
    echo "PRESENT  Zone=${zone} Phase=${phase} Cycle=${cycle} UPC=${upc}"
    present=$((present + 1))
  fi
done <<'EOF'
A|Phase 1|Cycle 1|N/01007/04002/DL
A|Phase 1|Cycle 2|N/01007/04002/DL
A|Phase 1|Cycle 2|N/08004/01001/HR
A|Phase 1|Cycle 2|N/09001/01002/PB
A|Phase 2|Cycle 1|N/02001/01005/HR
A|Phase 2|Cycle 1|N/08021/05001/HP
A|Phase 2|Cycle 1|N/08035/04017/UK
A|Phase 2|Cycle 1|N/08035/04011/UK
A|Phase 2|Cycle 1|N/03008/05001/HR
B|Phase 1|Cycle 1|N/02016/01010/GJ
B|Phase 1|Cycle 2|N/02016/01010/GJ
B|Phase 2|Cycle 1|N/02001/11001/GJ
B|Phase 2|Cycle 1|N/02001/10003/GJ
B|Phase 2|Cycle 1|N/02001/16003/GJ
C|Phase 1|Cycle 1|N/02018/04001/MP
C|Phase 1|Cycle 1|M/04014/07001/MH-RCW
C|Phase 1|Cycle 1|N/02009/09002/MH
C|Phase 1|Cycle 1|N/04004/07001/MP
C|Phase 1|Cycle 1|N/08028/03001/MP
C|Phase 1|Cycle 2|M/04014/07001/MH-RCW
C|Phase 1|Cycle 2|N/02009/09002/MH
C|Phase 1|Cycle 2|N/04004/07001/MP
C|Phase 1|Cycle 2|N/08028/03001/MP
C|Phase 1|Cycle 3|N/02009/09002/MH
C|Phase 2|Cycle 1|N/04004/03002/MP
C|Phase 2|Cycle 1|N/02009/09002/MH
C|Phase 2|Cycle 1|N/09020/01002/MH
C|Phase 2|Cycle 1|N/09020/01004/MH
C|Phase 2|Cycle 1|N/09020/01003/MH
C|Phase 2|Cycle 1|N/05015/02005/MH
D|Phase 1|Cycle 2|N/04022/04001/TN
D|Phase 1|Cycle 2|N/02002/12001/KA
D|Phase 1|Cycle 2|N/2004/21002/AP
D|Phase 1|Cycle 2|N/08006/02001/AP
D|Phase 1|Cycle 1|N/04022/04001/TN
D|Phase 1|Cycle 1|N/08006/02001/AP
D|Phase 1|Cycle 1|N/2004/21002/AP
D|Phase 1|Cycle 1|N/03006/02001/AP
E|Phase 1|Cycle 1|N/02021/04003/UP
E|Phase 1|Cycle 2|N/02023/01002/BR
E|Phase 1|Cycle 2|N/02005/16001/JH
E|Phase 1|Cycle 2|N/02022/01001/UP
E|Phase 1|Cycle 2|N/04020/04001/UP
E|Phase 1|Cycle 2|N/02021/04003/UP
E|Phase 1|Cycle 2|N/02005/19002/WB
E|Phase 2|Cycle 1|N/02027/01003/AS
E|Phase 2|Cycle 1|N/04001/24002/OR
EOF

echo "----"
echo "PRESENT=${present} MISSING=${missing}"
