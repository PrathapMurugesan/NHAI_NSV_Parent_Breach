import os
import pandas as pd
from src.ingestion.stretches import merge_parts, _PART_RE


def _w(root, name, lane, lo, hi, val):
    d = os.path.join(root, name, f"Lane={lane}")
    os.makedirs(d, exist_ok=True)
    ch = list(range(lo, hi, 10))
    pd.DataFrame({"Start_Chainage": ch, "IRI": [val] * len(ch)}).to_parquet(os.path.join(d, f"x_{name}_Roughness_IRI.parquet"))
    return os.path.join(root, name)


def test_overlap_taken_once_from_first_part(tmp_path):
    r = str(tmp_path)
    p1 = _w(r, "p1", "L1", 0, 100, 1.0)
    p2 = _w(r, "p2", "L1", 80, 200, 2.0)
    _w(r, "p2", "R1", 80, 200, 2.0)
    out = str(tmp_path / "o")
    merge_parts([{"branch": p1}, {"branch": p2}], out)
    df = pd.read_parquet(os.path.join(out, "Lane=L1", "merged_roughness_iri.parquet"))
    assert df["Start_Chainage"].is_unique and df["Start_Chainage"].min() == 0 and df["Start_Chainage"].max() == 190
    assert (df[df.Start_Chainage < 100].IRI == 1.0).all() and (df[df.Start_Chainage >= 100].IRI == 2.0).all()
    assert len(pd.read_parquet(os.path.join(out, "Lane=R1", "merged_roughness_iri.parquet"))) == 12


def test_part_names():
    assert _PART_RE.search("Backups_Part-2") and not _PART_RE.search("Asphalt")
