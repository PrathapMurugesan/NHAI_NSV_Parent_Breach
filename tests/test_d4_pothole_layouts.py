"""D4 pothole sheet with two layouts in one file (empty lower-case columns + real values in long vendor headers)."""
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.ingestion import d4_loader
from src.ingestion.d4_loader import load_d4_potholes, merge_duplicate_layouts

PROJ = "Multai-Chhindwara from Km. 0.000 to 75.592 section of NH-347"


def _mixed(n=3):
    """Real export layout: the typed lower-case columns come first and are all empty, the vendor headers hold the values."""
    return pd.DataFrame({
        "lane_no": pd.array([None] * n, dtype="string"),
        "chainage": pd.array([None] * n, dtype="Int64"),
        "from_ch_km": pd.array([None] * n, dtype="Int64"),
        "from_ch_m": pd.array([None] * n, dtype="Int64"),
        "area_sq_m": pd.array([None] * n, dtype="Float64"),
        "severity": pd.array([None] * n, dtype="string"),
        "type_of_defect": pd.array([None] * n, dtype="string"),
        "datetime": pd.to_datetime([None] * n),
        f"Lane No. > {PROJ}": ["L1", "R1", "L2"][:n],
        f"Chainage > {PROJ}": ["899.0", "902.0", "1500.0"][:n],
        f"FROM_CH_KM > 152 i.e the Kilometer > {PROJ}": ["0.0", "0.0", "1.0"][:n],
        f"FROM_CH_M > 977 i.e the Meter > {PROJ}": ["899.0", "902.0", "500.0"][:n],
        f"Area (in Sq m) > {PROJ}": ["0.04056", "0.04082", "0.1"][:n],
        f"Severity > {PROJ}": ["Delamination\n", "Low", "Moderate"][:n],
        f"TYPE OF DEFECT > {PROJ}": ["Potholes"] * n,
        f"Datetime > {PROJ}": ["2025-12-28 00:00:00"] * n,
    })


def test_merge_takes_the_values_from_the_vendor_headers():
    m = merge_duplicate_layouts(_mixed())
    assert m["lane_no"].tolist() == ["L1", "R1", "L2"]
    assert pd.api.types.is_numeric_dtype(m["from_ch_m"]) and m["from_ch_m"].tolist() == [899, 902, 500]
    assert pd.api.types.is_numeric_dtype(m["area_sq_m"]) and abs(float(m["area_sq_m"].iloc[0]) - 0.04056) < 1e-9
    assert pd.api.types.is_datetime64_any_dtype(m["datetime"]) and m["datetime"].notna().all()
    assert not any(" > " in c for c in m.columns)


def test_single_layout_is_unchanged():
    df = pd.DataFrame({"lane_no": ["L1"], "chainage": [5], "severity": ["Low"]})
    assert merge_duplicate_layouts(df) is df


def test_loader_reads_the_mixed_sheet(tmp_path, monkeypatch):
    d4 = tmp_path / "d4"
    d4.mkdir()
    name = "x_Potholes.parquet"
    (d4 / name).write_text("x")
    monkeypatch.setattr(d4_loader, "read_parquet_df", lambda path: _mixed())
    out = load_d4_potholes(str(d4))
    assert len(out) == 3
    assert out["Lane"].tolist() == ["L1", "R1", "L2"]
    assert out["Start_Chainage"].tolist() == [899, 902, 1500]


def test_all_empty_lane_column_no_longer_crashes(tmp_path, monkeypatch):
    d4 = tmp_path / "d4"
    d4.mkdir()
    (d4 / "x_Potholes.parquet").write_text("x")
    df = pd.DataFrame({"lane_no": pd.array([None, None], dtype="string"), "severity": ["Low", "Low"],
                       "chainage": [100, 200]})
    monkeypatch.setattr(d4_loader, "read_parquet_df", lambda path: df)
    out = load_d4_potholes(str(d4))
    assert out["Lane"].tolist() == ["Unknown", "Unknown"]


def test_title_row_inside_the_sheet_is_not_a_pothole(tmp_path, monkeypatch):
    d4 = tmp_path / "d4"
    d4.mkdir()
    (d4 / "x_Potholes.parquet").write_text("x")
    df = _mixed(3)
    title = {c: PROJ for c in df.columns if " > " in c}
    df = pd.concat([pd.DataFrame([title]), df.iloc[:0], df], ignore_index=True)
    df.loc[0, [c for c in df.columns if " > " not in c]] = None
    monkeypatch.setattr(d4_loader, "read_parquet_df", lambda path: df)
    out = load_d4_potholes(str(d4))
    assert out["Lane"].tolist() == ["L1", "R1", "L2"]
