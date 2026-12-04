import os
from config.settings import select_backup_dirs, find_latest_date_partition, find_lane_parent

KINDS = ["Roughness_IRI", "Rutting", "Raveling", "Cracking"]


def _touch(root, rel, names):
    d = os.path.join(root, *rel.split("/"))
    os.makedirs(d, exist_ok=True)
    for n in names:
        open(os.path.join(d, n), "wb").close()


def _legacy(root):
    d = find_latest_date_partition(root)
    p = os.path.join(root, d) if d else root
    return find_lane_parent(p) or p


def test_working_survey_unchanged(tmp_path):
    r = str(tmp_path)
    _touch(r, "year=2025/month=1/day=5/Variant=Default/Lane=L1", [f"x_{k}.parquet" for k in KINDS] + ["x_Patching.parquet"])
    leg = _legacy(r)
    assert select_backup_dirs(r, leg) == (leg, leg)


def test_latest_date_only_patching_falls_back(tmp_path):
    r = str(tmp_path)
    _touch(r, "year=2025/month=1/day=5/Variant=Default/Lane=L1", [f"x_{k}.parquet" for k in KINDS])
    _touch(r, "year=2025/month=3/day=9/Variant=Default/Lane=L1", ["x_Patching.parquet"])
    leg = _legacy(r)
    base, patch = select_backup_dirs(r, leg)
    assert "month=1" in base.replace("\\", "/")
    assert patch == leg


def test_sibling_project_branch_chosen(tmp_path):
    r = str(tmp_path)
    _touch(r, "year=2025/month=1/day=5/Project=A/Variant=Default/Lane=L1", ["x_Patching.parquet"])
    _touch(r, "year=2025/month=1/day=5/Project=B/Variant=Default/Lane=L1", [f"x_{k}.parquet" for k in KINDS])
    base, _ = select_backup_dirs(r, _legacy(r))
    assert "Project=B" in base


def test_nothing_usable_keeps_legacy(tmp_path):
    r = str(tmp_path)
    _touch(r, "year=2025/month=1/day=5/Variant=Default/Lane=L1", ["x_Patching.parquet"])
    leg = _legacy(r)
    assert select_backup_dirs(r, leg) == (leg, leg)


def _lane_files(root, rel, n_rows):
    import pandas as pd
    d = os.path.join(root, *rel.split("/"), "Lane=L1")
    os.makedirs(d, exist_ok=True)
    for k in KINDS:
        pd.DataFrame({"Start_Chainage": range(n_rows)}).to_parquet(os.path.join(d, f"x_{k}.parquet"))


def test_denser_project_beats_sparse_one(tmp_path):
    # AP case: two projects, same date, same defect kinds; the sparse one sorts first by name
    r = str(tmp_path)
    _touch(r, "year=2026/month=9/day=11/Pavement=Unknown/Variant=Default/Lane=L1", ["x_Patching.parquet"])      # latest date, Patching only
    _lane_files(r, "year=2026/month=9/day=11/Project=4 of Ichapuram/Pavement=Unknown/Variant=Default", 1814)
    _lane_files(r, "year=2026/month=9/day=11/Project=Icchapuram TOT/Pavement=Unknown/Variant=Default", 9670)
    _lane_files(r, "year=2026/month=8/day=20/Project=Icchapuram TOT_backup/Pavement=Unknown/Variant=Default", 9670)
    leg = _legacy(r)
    assert "Project=" not in leg.replace("\\", "/")          # normal rule lands on the Patching-only branch
    base, _ = select_backup_dirs(r, leg)
    b = base.replace("\\", "/")
    assert "Icchapuram TOT/" in b + "/" and "month=9" in b


def test_same_size_uploads_still_pick_latest(tmp_path):
    # TN case: re-uploads of the same data (row counts differ by 2) -> latest date wins
    r = str(tmp_path)
    _touch(r, "year=2026/month=9/day=9/Pavement=Unknown/Variant=Default/Lane=L1", ["x_Patching.parquet"])
    _lane_files(r, "year=2026/month=9/day=9/Project=Backup/Pavement=Unknown/Variant=Default", 3841)
    _lane_files(r, "year=2026/month=8/day=11/Project=Backup/Pavement=Unknown/Variant=Default", 3843)
    base, _ = select_backup_dirs(r, _legacy(r))
    assert "month=9" in base.replace("\\", "/")
