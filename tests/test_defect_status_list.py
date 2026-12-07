import pandas as pd
import pytest

from defect_status.status import STATUS_COL, add_defect_status, build_status_list, status_for


def _raw():
    rows = [
        ("A", "Phase 1", "Cycle 1", "N/1/HR", 0),
        ("A", "Phase 1", "Cycle 2", "N/1/HR", 0),
        ("A", "Phase  2", "Cycle 1", "N/1/HR", 1),      # double space as in the workbook; latest of N/1/HR
        ("A", "Phase 1", "Cycle 3", "N/2/PB", 0),       # latest of N/2/PB
        ("A", "Phase 1", "Cycle 3", "N/2/PB", 0),       # second stretch of the same survey: own row, same status
        ("A", "Phase 1", "Cycle 1", "N/3/PB", None),    # not old / new structure -> left out
    ]
    return pd.DataFrame(rows, columns=["Zone", "Phase", "Cycle", "UPC code as per O&M master", "New Strcture"])


def test_latest_is_open_rest_closed():
    st = build_status_list(_raw())
    assert len(st) == 5 and "N_3_PB" not in set(st["UPC_key"])
    assert status_for(st, "N/1/HR", 2, 1) == "Open"
    assert status_for(st, "N_1_HR", 1, 1) == "Closed" and status_for(st, "N_1_HR", 1, 2) == "Closed"
    assert status_for(st, "N_2_PB", "Phase 1", "Cycle 3") == "Open"
    assert status_for(st, "N_9_XX", 1, 1) is None


def test_add_defect_status():
    st = build_status_list(_raw())
    df = pd.DataFrame({"x": [1, 2]})
    assert add_defect_status(df, st, "N_1_HR", 2, 1)[STATUS_COL].tolist() == ["Open", "Open"]
    assert add_defect_status(df, st, "N_1_HR", 1, 2)[STATUS_COL].tolist() == ["Closed", "Closed"]
    with pytest.raises(KeyError):
        add_defect_status(df, st, "N_9_XX", 1, 1)
