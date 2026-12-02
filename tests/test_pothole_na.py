import numpy as np
import pandas as pd

from src.processing.pothole import map_pothole_segments, build_segment_index, _as_float


def test_as_float_handles_pandas_na():
    assert np.isnan(_as_float(pd.NA))
    assert np.isnan(_as_float(None))
    assert _as_float("12.5") == 12.5


def test_map_pothole_segments_with_nullable_lat_lon_gives_float_columns():
    seg_df = pd.DataFrame({
        "Source_Lane_Folder": ["L1", "L1"], "Start_Chainage": [0, 10], "End_Chainage": [10, 20],
        "Start_Lat": pd.array([pd.NA, 12.5], dtype="Float64"), "Start_Lon": pd.array([pd.NA, 77.1], dtype="Float64"),
        "Image_Name": ["a.jpg", "b.jpg"], "SurveyDate": ["2026-01-01", "2026-01-01"]})
    seg = build_segment_index(seg_df)
    potholes = pd.DataFrame({"Lane": ["L1", "L1"], "Start_Chainage": [5, 15]})
    m = map_pothole_segments(potholes, seg)
    lat = pd.to_numeric(m["lat"], errors="coerce").astype(float)      # the line that crashed in process_potholes
    assert np.isnan(lat.iloc[0]) and lat.iloc[1] == 12.5
