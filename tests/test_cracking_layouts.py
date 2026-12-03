import numpy as np
import pandas as pd

from src.ingestion.cracking_layouts import standardize_cracking_layouts


def test_template_format_is_untouched():
    df = pd.DataFrame({"Lane": ["L1"] * 3, "Start_Chainage": [0, 10, 20], "End_Chainage": [10, 20, 30],
                       "Percent_Area": [0.1, 0.0, 2.0], "Area_Sum": [0.01, 0, 0.7]})
    assert standardize_cracking_layouts(df) is df


def test_up_style_crack_events_binned_to_10m_with_zero_fill():
    df = pd.DataFrame({"Lane": ["L1"] * 4, "CHAINAGE": [12.0, 14.0, 37.0, 38.0],
                       "LENGTH": [400, 500, 1000, 1000], "WIDTH": [6.0, 6.0, 5.0, 5.0],
                       "AREA": [np.nan] * 4, "Crack Area": [2400.0, 3000.0, 5000.0, 5000.0]})
    out = standardize_cracking_layouts(df)
    assert list(out["Start_Chainage"]) == [10, 20, 30]
    assert list(out["End_Chainage"]) == [20, 30, 40]
    assert np.isclose(out.loc[0, "Area_Sum"], 5400 / 1e6)          # mm2 -> m2
    assert out.loc[1, "Area_Sum"] == 0 and out.loc[1, "Percent_Area"] == 0
    assert np.isclose(out.loc[2, "Percent_Area"], 10000 / 1e6 / 35 * 100)


def test_mh_style_text_columns_lat_lon_and_side_table_rows():
    df = pd.DataFrame({"Lane": ["L1"] * 3, "Chainage(m)": ["440004.82", "440015.5", None],
                       "Crack Area(sq_mm)": ["1980.5", "4208.3", None], "Latitude(deg)": ["19.1", "19.2", None],
                       "Longitude(deg)": ["73.1", "73.2", None]})
    out = standardize_cracking_layouts(df)
    assert list(out["Start_Chainage"]) == [440000, 440010]
    assert out.loc[0, "Start_Latitude"] == 19.1 and out.loc[1, "Start_Longitude"] == 73.2


def test_hp_style_per_metre_percent_averaged_per_10m():
    df = pd.DataFrame({"Lane": ["L1"] * 20, "Chainage": np.arange(1000.0, 1020.0),
                       "Cracks Percentage": [10.0] * 10 + [0.0] * 10, "Chainage (m)": np.arange(20.0)})
    out = standardize_cracking_layouts(df)
    assert list(out["Start_Chainage"]) == [1000, 1010]
    assert list(out["Percent_Area"]) == [10.0, 0.0]
    assert np.isclose(out.loc[0, "Area_Sum"], 3.5)


def test_bad_lane_skipped_good_lane_kept():
    good = pd.DataFrame({"Lane": ["L1"] * 2, "CHAINAGE": [5.0, 6.0], "Crack Area": [1e6, 1e6]})
    iri = pd.DataFrame({"Lane": ["R1"] * 2, "Road meter [m]": [1.0, 2.0], "System 1 IRI [mm/m]": [3.0, 4.0]})
    zeros = pd.DataFrame({"Lane": ["L2"] * 2, "CHAINAGE": [0.0, 0.0], "LENGTH MM": [0, 0], "WIDTH MM": [0, 0]})
    out = standardize_cracking_layouts(pd.concat([good, iri, zeros], ignore_index=True))
    assert set(out["Lane"]) == {"L1"}


def test_all_lanes_unusable_gives_empty():
    iri = pd.DataFrame({"Lane": ["R1"] * 2, "Road meter [m]": [1.0, 2.0]})
    assert standardize_cracking_layouts(iri).empty


def test_hp_percent_area_side_table_is_not_taken_as_crack_area():
    n = 30
    df = pd.DataFrame({"Lane": ["L1"] * n, "Chainage": np.arange(1000.0, 1000.0 + n),
                       "Cracks Percentage": [10.0] * n,
                       "% Area": [13.3] + [np.nan] * (n - 1)})          # sparse 100 m summary column
    out = standardize_cracking_layouts(df)
    assert list(out["Start_Chainage"]) == [1000, 1010, 1020]            # full per-metre coverage, not 1 segment
    assert list(out["Percent_Area"]) == [10.0, 10.0, 10.0]
