"""Excel list for the Open/Closed defect status: old structure (697) + new structure (98) of PMM LIST.xlsx.
    python defect_status/build_status_list.py "PMM LIST.xlsx" [out.xlsx]
Sheet Status_List (filter on Structure = Old / New, Zone, Phase, Cycle, Status ...): one row per survey row of the workbook with
S_No, Zone, Phase, Cycle, UPC, Survey_UPC, Structure, Is_Multi_Stretch, Scope_Type, Survey dates, RO, Year, Is_Latest, Status.
Status: latest phase+cycle of a UPC = Open (to be filled from PMM data), every other phase/cycle = Closed.
Sheet Summary: counts per structure.
"""
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from defect_status.status import load_status_list  # noqa: E402

src = sys.argv[1] if len(sys.argv) > 1 else "PMM LIST.xlsx"
dst = sys.argv[2] if len(sys.argv) > 2 else "defect_status_list.xlsx"
st = load_status_list(src).drop(columns="UPC_key")
for c in ("Survey_Start", "Survey_End"):
    st[c] = pd.to_datetime(st[c], errors="coerce").dt.date
summary = (st.groupby(["Structure", "Status"]).size().unstack(fill_value=0)
           .assign(Total=lambda d: d.sum(axis=1)).reset_index())
summary.loc[len(summary)] = ["Total"] + [int(summary[c].sum()) for c in summary.columns[1:]]

with pd.ExcelWriter(dst, engine="openpyxl") as xw:
    st.to_excel(xw, sheet_name="Status_List", index=False)
    summary.to_excel(xw, sheet_name="Summary", index=False)
    for name, df in (("Status_List", st), ("Summary", summary)):
        ws = xw.sheets[name]
        ws.freeze_panes = "A2"
        ws.auto_filter.ref = ws.dimensions
        for i, c in enumerate(df.columns):
            ws.column_dimensions[chr(65 + i)].width = min(55, max(len(str(c)) + 3, int(df[c].astype(str).str.len().max()) + 2))
print(f"{len(st)} rows -> {dst}")
print(summary.to_string(index=False))
