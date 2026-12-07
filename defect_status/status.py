"""Open / Closed status for defects, from 'PMM LIST.xlsx'.

Rule: take the old structure (New Strcture = 0, 697 rows) and the new structure (= 1, 98 rows). For each UPC the LATEST
phase + cycle is 'Open' (to be filled from the PMM data), every other phase / cycle is 'Closed'.

    status = load_status_list("PMM LIST.xlsx")                                     # Zone, Phase, Cycle, UPC, Structure, Status
    df = add_defect_status(df, status, upc="N_06037_02006_HR", phase=1, cycle=2)   # adds df["defect_status"]
"""

import re
from typing import Optional

import pandas as pd

OPEN, CLOSED = "Open", "Closed"
STATUS_COL = "defect_status"
_UPC_COL = "UPC code as per O&M master"
_SURVEY_UPC_COL = "UPC as per survey conducted"   # used only when the master UPC is blank (as the workbook's Concat does)
_DETAILS = {"S. No.": "S_No", "Scope Type (Scope / Additional / De-scoped)": "Scope_Type",
            "Actual Survey Start Date": "Survey_Start", "Actual Survey End Date": "Survey_End",
            "R0": "RO", "Year": "Year"}
LIST_COLS = ["S_No", "Zone", "Phase", "Cycle", "UPC", "Survey_UPC", "Structure", "Is_Multi_Stretch", "Scope_Type", "Survey_Start",
             "Survey_End", "RO", "Year", "Is_Latest", "Status", "UPC_key"]
_STRUCT_COL = "New Strcture"                      # (sic) 0 = old structure, 1 = new structure


def upc_key(upc: str) -> str:
    """N/06037/02006/HR -> N_06037_02006_HR (the form used in the batch files)."""
    return re.sub(r"[\s/\\]+", "_", str(upc).strip())


def _num(value) -> Optional[int]:
    """'Phase  3' -> 3, 'Cycle 2' -> 2, 2 -> 2."""
    m = re.search(r"\d+", str(value))
    return int(m.group()) if m else None


def build_status_list(raw: pd.DataFrame) -> pd.DataFrame:
    """One row per old / new structure row of the workbook, with Status = Open (latest phase+cycle of the UPC) or Closed."""
    df = raw[raw[_STRUCT_COL].isin([0, 1])].copy()
    upc = df[_UPC_COL].astype(str).str.strip()
    if _SURVEY_UPC_COL in df.columns:
        upc = upc.where(df[_UPC_COL].notna(), df[_SURVEY_UPC_COL].astype(str).str.strip())
    df["UPC"] = upc
    df["Phase"], df["Cycle"] = df["Phase"].map(_num), df["Cycle"].map(_num)
    df = df.dropna(subset=["Phase", "Cycle"]).astype({"Phase": int, "Cycle": int})
    df = df[~df["UPC"].isin(["", "nan"])]
    df["UPC_key"] = df["UPC"].map(upc_key)
    df["Structure"] = df[_STRUCT_COL].map({0: "Old", 1: "New"})

    # latest = highest phase, then highest cycle inside it
    rank = df["Phase"] * 1000 + df["Cycle"]
    latest = rank == rank.groupby(df["UPC_key"]).transform("max")
    df["Is_Latest"] = latest.map({True: "Yes", False: "No"})
    df["Status"] = latest.map({True: OPEN, False: CLOSED})
    df = df.rename(columns=_DETAILS)
    # several rows with the same UPC + phase + cycle = a survey with several stretches (projects)
    n = df.groupby(["UPC_key", "Phase", "Cycle"])["UPC"].transform("size")
    df["Is_Multi_Stretch"] = (n > 1).map({True: "Yes", False: "No"})
    sv = df[_SURVEY_UPC_COL] if _SURVEY_UPC_COL in df.columns else pd.Series("", index=df.index)
    df["Survey_UPC"] = sv.fillna("").astype(str).str.strip()
    for col in LIST_COLS:
        if col not in df.columns:
            df[col] = ""
    return df.sort_values(["UPC_key", "Phase", "Cycle", "Survey_UPC"])[LIST_COLS].reset_index(drop=True)


def load_status_list(path: str) -> pd.DataFrame:
    return build_status_list(pd.read_excel(path))


def status_for(status: pd.DataFrame, upc: str, phase, cycle) -> Optional[str]:
    """'Open' / 'Closed' for a UPC + phase + cycle, or None when it is not in the list."""
    hit = status[(status["UPC_key"] == upc_key(upc)) & (status["Phase"] == _num(phase)) & (status["Cycle"] == _num(cycle))]
    return None if hit.empty else str(hit["Status"].iloc[0])


def fill_open_from_pmm(df: pd.DataFrame, pmm: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """HOOK: the 'Open' records are to be filled from the PMM data. Not available yet, so they stay 'Open'."""
    return df


def add_defect_status(df: pd.DataFrame, status: pd.DataFrame, upc: str, phase, cycle,
                      pmm: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """Add `defect_status` to all rows of `df` (one survey). A survey not in the list raises."""
    value = status_for(status, upc, phase, cycle)
    if value is None:
        raise KeyError(f"survey not in the PMM status list: {upc} phase {phase} cycle {cycle}")
    out = df.copy()
    out[STATUS_COL] = value
    return fill_open_from_pmm(out, pmm) if value == OPEN else out
