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


def _st(n):
    from src.ingestion.stretches import Stretch
    return Stretch(n=n, project=f"P{n}", stretch_name=f"P{n}", nsv_date="d", d_dirs={1: f"d{n}"}, backup_base="b", patching_base="b")


def test_shared_backup_is_cut_between_the_ranges(monkeypatch):
    import src.ingestion.stretches as s
    r = {"d1": (256000, 307000), "d2": (315000, 342000)}
    monkeypatch.setattr(s, "_d1_range", lambda st, upc: r[f"d{st.n}"])
    monkeypatch.setattr(s, "_branch_range", lambda b: (249000, 349100))
    out = s.split_shared_backup([_st(1), _st(2)], "U")
    assert [(x.n, x.ch_lo, x.ch_hi) for x in out] == [(1, None, 311000.0), (2, 311000.0, None)]


def test_stretch_without_backup_data_is_left_out(monkeypatch):
    import src.ingestion.stretches as s
    r = {"d1": (30000, 60000), "d2": (60000, 92000)}
    monkeypatch.setattr(s, "_d1_range", lambda st, upc: r[f"d{st.n}"])
    monkeypatch.setattr(s, "_branch_range", lambda b: (2800, 61490))
    out = s.split_shared_backup([_st(1), _st(2)], "U")
    assert len(out) == 1 and out[0].project == "P1" and out[0].dropped == ["P2"] and out[0].ch_lo is None and out[0].ch_hi is None


def test_unreadable_d1_keeps_old_behaviour(monkeypatch):
    import src.ingestion.stretches as s
    monkeypatch.setattr(s, "_d1_range", lambda st, upc: None)
    monkeypatch.setattr(s, "_branch_range", lambda b: (0, 1))
    assert s.split_shared_backup([_st(1), _st(2)], "U") == []


def test_slice_branch_keeps_the_range(tmp_path):
    b = _w(str(tmp_path), "b", "L1", 0, 200, 1.0)
    o = s_out = str(tmp_path / "o")
    from src.ingestion.stretches import slice_branch
    slice_branch(b, 50, 120, o)
    df = pd.read_parquet(os.path.join(o, "Lane=L1", "sliced_roughness_iri.parquet"))
    assert df.Start_Chainage.min() == 50 and df.Start_Chainage.max() == 110
