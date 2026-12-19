import json

import pytest

from ingest.holdout import Holdout, load_holdout


def test_refuses_sealed_range_and_explicit_dates():
    h = Holdout("2026-11-01", "2026-11-03",
                ["2026-11-01", "2026-11-02", "2026-11-03"])
    assert h.refuses("2026-11-01")
    assert h.refuses("2026-11-03")
    assert not h.refuses("2026-10-31")
    with pytest.raises(PermissionError):
        h.check("2026-09-15", "2026-11-02")


def test_load_real_holdout_config():
    h = load_holdout("config/holdout.json")
    assert h.refuses("2026-11-01")
    assert h.refuses("2026-11-27")
    assert not h.refuses("2026-09-15")


def test_missing_config_fails_closed(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_holdout(tmp_path / "missing.json")


def test_incomplete_dates_fails_closed():
    with pytest.raises(ValueError):
        Holdout("2026-11-01", "2026-11-03", ["2026-11-01"])
