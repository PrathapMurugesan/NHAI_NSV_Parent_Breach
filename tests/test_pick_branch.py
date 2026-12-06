"""pick_branch: equally complete branches -> the one with real values wins, not the one whose name sorts first."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.ingestion import stretches


def test_branch_with_values_wins_the_tie(monkeypatch):
    c = [{"branch": "b/Pavement=Flexible", "date": 20260919, "kinds": 4}, {"branch": "b/Pavement=Rigid", "date": 20260919, "kinds": 4}]
    monkeypatch.setattr(stretches, "_branch_rows", lambda b: 100)
    monkeypatch.setattr(stretches, "_branch_values", lambda b: 0 if "Flexible" in b else 100)
    assert stretches.pick_branch(c)["branch"].endswith("Rigid")
    monkeypatch.setattr(stretches, "_branch_values", lambda b: 100 if "Flexible" in b else 0)
    assert stretches.pick_branch(c)["branch"].endswith("Flexible")


def test_more_defect_kinds_beats_date(monkeypatch):
    c = [{"branch": "a", "date": 20260101, "kinds": 4}, {"branch": "b", "date": 20260901, "kinds": 2}]
    assert stretches.pick_branch(c)["branch"] == "a"
