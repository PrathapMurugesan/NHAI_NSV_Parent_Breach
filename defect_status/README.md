# defect_status

Open / Closed status for defects, from `PMM LIST.xlsx` (old structure 697 + new structure 98 = 795 rows).

- Per UPC, the latest phase + cycle = **Open** (to be filled from PMM data), every older phase/cycle = **Closed**.
- Multi-stretch surveys (same UPC + phase + cycle, several rows) are flagged `Is_Multi_Stretch`; all stretches share the survey's status.
- `status.py` – logic (`load_status_list`, `status_for`, `add_defect_status`, `fill_open_from_pmm` hook for the PMM data).
- `build_status_list.py` – builds the Excel: `python defect_status/build_status_list.py "PMM LIST.xlsx" defect_status/defect_status_list.xlsx`
- `defect_status_list.xlsx` – current list (465 Open, 330 Closed).
