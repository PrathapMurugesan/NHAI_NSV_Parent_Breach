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
