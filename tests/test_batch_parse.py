import argparse

import pytest

import main
from config.settings import PipelineSettings, normalize_upc


@pytest.fixture
def base():
    return PipelineSettings.from_cli(argparse.Namespace(zone="B", phase="2", cycle="1", upc="N_07024_01001_GJ", data_root=None))


def test_normalize_upc_slashes_to_underscores_keeps_hyphen():
    assert normalize_upc("N/02018/02001/RJ") == "N_02018_02001_RJ"
    assert normalize_upc(" N_08025_05001_JH-RCW ") == "N_08025_05001_JH-RCW"


def test_cli_upc_with_slashes_is_normalised():
    s = PipelineSettings.from_cli(argparse.Namespace(zone="B", phase="3", cycle="1", upc="N/02018/02001/RJ", data_root=None))
    assert s.upc == "N_02018_02001_RJ"


@pytest.mark.parametrize("line,expected", [
    ("N/02018/02001/RJ B 3 1", ("N_02018_02001_RJ", "B", "3", "1")),       # slash UPC first (was read as zone)
    ("N_08025_05001_JH-RCW E 1 1", ("N_08025_05001_JH-RCW", "E", "1", "1")),
    ("North 1 1 N/01/02/GJ", ("N_01_02_GJ", "North", "1", "1")),           # zone first
])
def test_parse_batch_entry(line, expected, base):
    assert main.parse_batch_entry(line, base) == expected


def test_parse_batch_entry_upc_only_uses_defaults(base):
    assert main.parse_batch_entry("N/01/02/GJ", base) == ("N_01_02_GJ", "B", "2", "1")


def test_check_dependencies_reports_missing(monkeypatch):
    monkeypatch.setattr(main, "REQUIRED_MODULES", ("openpyxl", "no_such_module_xyz"))
    assert main.check_dependencies() == ["no_such_module_xyz"]
