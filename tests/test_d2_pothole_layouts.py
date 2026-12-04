"""G8: D2 pothole sheets that hold two layouts in one file (empty lower-case export columns + the real values in
'AREA' / 'Lane Number' / 'LRP_CHAINAGE') must load, not be dropped."""
import numpy as np
import pandas as pd

from src.processing.pothole import load_d2_potholes

NA = pd.NA


def _write(tmp_path, df, name="ZC_P1_C1_N_X_Comparison as per CA_Potholes.parquet"):
    d = tmp_path / "d2"
    d.mkdir()
    df.to_parquet(d / name)
    return str(d)


def test_mixed_layout_pb_style(tmp_path):
    df = pd.DataFrame({
        "chainage": [12664, 12700], "severity": ["Moderate", "Low"], "lane_no": [NA, NA], "area_sq_m": [NA, NA],
        "AREA": [0.044, 0.02], "AVE_DEPTH": [15.8, 10.0], "MAX_DEPTH": [30.0, 20.0], "Lane Number": ["L1", "R2"],
    })
    out, f = load_d2_potholes(_write(tmp_path, df))
    assert f is not None and len(out) == 2
    assert out["Lane"].tolist() == ["L1", "R2"]
    assert out["Area_sq_m"].tolist() == [0.044, 0.02]
    assert out["Max_Depth_mm"].tolist() == [30.0, 20.0]
    assert out["Start_Chainage"].tolist() == [12664, 12700]


def test_chainage_only_in_lrp_column(tmp_path):
    df = pd.DataFrame({
        "severity": ["Moderate\n"], "chainage": [NA], "lane_no": [NA], "AREA": [0.009],
        "Lane Number": ["L3"], "LRP_CHAINAGE": [595843.0],
    })
    out, _ = load_d2_potholes(_write(tmp_path, df))
    assert len(out) == 1 and out["Start_Chainage"].iloc[0] == 595843
    assert out["Severity"].iloc[0] == "Moderate" and out["Lane"].iloc[0] == "L3"


def test_clean_single_layout_still_loads(tmp_path):
    df = pd.DataFrame({"Chainage": [405030.9], "Lane No.": ["L1"], "Area (in Sq m)": [0.018],
                       "Max Depth (in mm)": [22.8], "Average Depth (in mm)": [12.7], "Severity": ["Low"]})
    out, _ = load_d2_potholes(_write(tmp_path, df, "ZC_P1_C1_N_X_Potholes (With Delamination).parquet"))
    assert len(out) == 1 and out["Average_Depth_mm"].iloc[0] == 12.7 and out["Area_sq_m"].iloc[0] == 0.018


def test_older_upload_used_when_latest_has_no_pothole_sheet(tmp_path):
    from src.processing.pothole import load_d2_potholes_any_date
    root = tmp_path / "UPC=X"
    new_d2 = root / "year=2026" / "month=09" / "day=12" / "Deliverable=Deliverable - 2"
    old_d2 = root / "year=2026" / "month=08" / "day=04" / "Deliverable=Deliverable - 2"
    new_d2.mkdir(parents=True); old_d2.mkdir(parents=True)
    pd.DataFrame({"a": [1]}).to_parquet(new_d2 / "ZC_X_Comparison_Roughness.parquet")
    pd.DataFrame({"Chainage": [405030.9], "Lane No.": ["L1"], "Severity": ["Low"]}).to_parquet(old_d2 / "ZC_X_Potholes.parquet")
    out, f = load_d2_potholes_any_date(new_d2.as_posix())
    assert len(out) == 1 and f.endswith("Potholes.parquet")


def test_without_delamination_sheet_preferred_over_with(tmp_path):
    d = tmp_path / "d2"
    d.mkdir()
    big = pd.DataFrame({"Chainage": [1000.0 + i for i in range(50)], "Lane No.": ["L1"] * 50, "Severity": ["Low"] * 50})
    small = big.head(5)
    big.to_parquet(d / "ZC_X_Comparison_Potholes (With Delamination).parquet")
    small.to_parquet(d / "ZC_X_Comparison_Potholes (Without Delamination).parquet")
    out, f = load_d2_potholes(d.as_posix())
    assert len(out) == 5 and "Without" in f


def test_with_delamination_used_when_it_is_the_only_sheet(tmp_path):
    d = tmp_path / "d2"
    d.mkdir()
    pd.DataFrame({"Chainage": [1000.0, 1010.0], "Lane No.": ["L1", "L1"]}).to_parquet(d / "ZC_X_Potholes (With Delamination).parquet")
    out, _ = load_d2_potholes(d.as_posix())
    assert len(out) == 2
