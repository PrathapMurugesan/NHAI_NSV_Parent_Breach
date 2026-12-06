"""Several stretches in one survey: pairing of project names, discovery, and unique IDs after appending."""
import os
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.ingestion.stretches import cluster_names, discover_stretches, name_score, pair_names
from src.output.id_keys import apply_run_key, apply_stretch_key, max_display_counter, offset_display_ids

P1 = "2L PS of Chhindwara-Narsinghpur from Km. 97.600 to 210.010 section of NH-547"
P2 = "2L PS of Multai-Chhindwara from Km. 0.000 to 75.592 and Chhindwara-Seoni from Km. 91.066 to 152.351 section of NH-347"
P3 = "2L PS of Saoner-Chhindwara from Km.0.000 to 75.460 and Chhindwara Ring Road from Km. 0.000 to 57.070 section of NH-547"


def test_name_score_equal_prefix_and_other():
    assert name_score(P1, P1) > name_score(P1, P1[:60]) > 0
    assert name_score(P2, P2[:80]) > 0            # the Stretch= folder name is cut short
    assert name_score(P1, P3) == 0
    assert name_score("abc", "abc def") == 0      # too short to count


def test_pair_names_cut_short_and_full():
    stretch_names = [P1[:70], P2[:80], P3[:70], P1, P2, P3]          # an older upload with cut names and a newer with full names
    got = pair_names([P1, P2, P3], stretch_names)
    assert got == {P1: P1, P2: P2, P3: P3}


def test_pair_names_ambiguous_raises():
    a, b = "x" * 30 + " one", "x" * 30 + " two"
    with pytest.raises(ValueError):
        pair_names(["x" * 30], [a, b])          # a cut-short project name that fits two Stretch folders equally


S1, S2, S3 = "Chhindwara-Narsinghpur-A1", "Multai-Chhindwara-Seoni-B2", "Saoner-Chhindwara-Ring-C3"      # short: Windows path length


def _touch(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, "w").write("x")


def _survey(tmp_path):
    nsv = tmp_path / "Source=NSV" / "UPC=U"
    bak = tmp_path / "Source=NSV_Backup" / "UPC=U"
    for date, names in (("year=2026/month=08/day=24", [S1, S2]), ("year=2026/month=09/day=19", [S1, S2, S3])):
        for nm in names:
            for d in (1, 2, 3, 4):
                _touch(str(nsv / date / f"Stretch={nm}" / f"Deliverable=Deliverable - {d}" / "f.parquet"))
    for proj in (S1, S2, S3):
        for kind in ("Roughness_IRI", "Rutting", "Raveling", "Cracking"):
            _touch(str(bak / "year=2026/month=09/day=20" / f"Project={proj}" / "Pavement=Unknown/Variant=Default/Lane=L1" / f"U_{kind}.parquet"))
    return SimpleNamespace(nsv_upc_root=str(nsv), backup_upc_root=str(bak))


def test_discover_stretches_pairs_each_project_with_latest_full_stretch(tmp_path):
    st = discover_stretches(_survey(tmp_path))
    assert [s.project for s in st] == sorted([S1, S2, S3])
    assert [s.n for s in st] == [1, 2, 3]
    for s in st:
        assert s.stretch_name == s.project and s.nsv_date.endswith("day=19")        # newest upload
        assert set(s.d_dirs) == {1, 2, 3, 4}
        assert s.d_dirs[2].replace("\\", "/").endswith(f"Stretch={s.project}/Deliverable=Deliverable - 2")
        assert "/Lane=" not in s.backup_base and s.backup_base.replace("\\", "/").endswith("Variant=Default")


def test_discover_raises_when_a_stretch_has_no_backup(tmp_path):
    s = _survey(tmp_path)
    import shutil
    for d in os.listdir(os.path.join(s.backup_upc_root, "year=2026/month=09/day=20")):
        if "Saoner" in d:
            shutil.rmtree(os.path.join(s.backup_upc_root, "year=2026/month=09/day=20", d))
    with pytest.raises(ValueError):
        discover_stretches(s)


def test_suffix_generic(tmp_path):
    s = _survey(tmp_path)
    bak = tmp_path / "Source=NSV_Backup" / "UPC=U"
    for proj in (S1 + "_backup", S2 + "_backup_C", "Asphalt", "ROOT"):               # same project with a suffix / old generic names
        for kind in ("Roughness_IRI", "Rutting", "Raveling", "Cracking"):
            _touch(str(bak / "year=2026/month=07/day=31" / f"Project={proj}" / "Pavement=Unknown/Variant=Default/Lane=L1" / f"U_{kind}.parquet"))
    st = discover_stretches(s)
    assert [x.project for x in st] == sorted([S1, S2, S3])
    assert all("_backup" not in x.backup_base and "Asphalt" not in x.backup_base and "ROOT" not in x.backup_base for x in st)   # the newer named upload wins


def test_cut_short_and_full_stretch_names_are_one_stretch():
    names = [P1[:70], P2[:80], P3[:70], P1, P2, P3]
    cl = cluster_names(names)
    assert len(cl) == 3 and sorted(c[0] for c in cl) == sorted([P1, P2, P3])


def test_no_stretch_folders_but_backup_parts_raises(tmp_path):
    s = _survey(tmp_path)
    import shutil
    shutil.rmtree(s.nsv_upc_root)
    os.makedirs(s.nsv_upc_root)
    with pytest.raises(ValueError):
        discover_stretches(s)


def test_same_backup_data_under_two_stretches_runs_as_one_survey(tmp_path, monkeypatch):
    from src.ingestion import stretches
    monkeypatch.setattr(stretches, "_fingerprint", lambda branch: (100, 1))
    assert discover_stretches(_survey(tmp_path)) == []


def _tables(upc, n_rows):
    ids = [f"{upc}_master_roughness_as_per_ca_{i:06d}" for i in range(1, n_rows + 1)]
    return {
        "master_roughness_parent": pd.DataFrame({
            "id": ids, "parent_id": [None] * n_rows,
            "display_defect_id": [f"D/110125/N/{i:05d}" for i in range(1, n_rows + 1)],
            "defect_id": [f"D/110125/N/{upc}/70/Roughness/{i:04d}" for i in range(1, n_rows + 1)]}),
        "master_chainage": pd.DataFrame({"id": [f"{upc}_LHS_0_1000"], "start": [0]}),
    }


def test_ids_and_display_numbers_unique_across_stretches_and_run_key_compatible():
    upc = "N_03010_02002_MP"
    s1 = offset_display_ids(apply_stretch_key(_tables(upc, 3), upc, 1), 0)
    off = max_display_counter(s1)
    assert off == 3
    s2 = offset_display_ids(apply_stretch_key(_tables(upc, 2), upc, 2), off)
    k1, _ = apply_run_key(s1, upc, 2, 1)
    k2, _ = apply_run_key(s2, upc, 2, 1)
    allp = pd.concat([k1["master_roughness_parent"], k2["master_roughness_parent"]], ignore_index=True)
    assert allp["id"].is_unique and allp["display_defect_id"].is_unique and allp["defect_id"].is_unique
    assert allp["id"].iloc[0] == f"{upc}_P2_C1_S1_master_roughness_as_per_ca_000001"
    assert allp["id"].iloc[3] == f"{upc}_P2_C1_S2_master_roughness_as_per_ca_000001"
    assert allp["display_defect_id"].tolist() == [f"D/110125/N/{i:05d}" for i in range(1, 6)]
    assert allp["defect_id"].iloc[3] == f"D/110125/N/{upc}_P2_C1_S2/70/Roughness/0001"
    assert pd.concat([k1["master_chainage"], k2["master_chainage"]])["id"].is_unique


def test_single_run_key_unchanged_by_the_new_pattern():
    upc = "N_07024_01001_GJ"
    t, _ = apply_run_key(_tables(upc, 1), upc, 1, 1)
    assert t["master_roughness_parent"]["id"].iloc[0] == f"{upc}_P1_C1_master_roughness_as_per_ca_000001"
    assert t["master_roughness_parent"]["defect_id"].iloc[0] == f"D/110125/N/{upc}_P1_C1/70/Roughness/0001"
    t2, changed = apply_run_key(t, upc, 1, 1)                  # idempotent
    assert sum(changed.values()) == 0
