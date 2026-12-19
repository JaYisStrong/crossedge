from __future__ import annotations

import json
from pathlib import Path

import pytest

from crossedge_v2.holdout import HoldoutGuard
from crossedge_v2.training_replay import (
    APPROVED_TRAINING_DATES,
    load_cached_gamma_event,
    replay_scope,
    validate_training_dates,
)


ROOT = Path(__file__).resolve().parents[1]


def _guard() -> HoldoutGuard:
    return HoldoutGuard.load(ROOT / "config" / "holdout.json")


def test_training_dates_are_only_the_approved_non_holdout_set():
    guard = _guard()
    approved = validate_training_dates(["2026-09-15", "2026-11-28"], guard)
    assert approved == ("2026-09-15", "2026-11-28")
    assert set(APPROVED_TRAINING_DATES) == {
        "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18",
        "2026-09-19", "2026-11-28",
    }
    # Holdout dates fail through the sealed guard before anything else.
    with pytest.raises(PermissionError):
        validate_training_dates(["2026-11-02"], guard)
    # A non-holdout but unapproved date is still refused: only the approved
    # training dates may be replayed in this phase.
    with pytest.raises(ValueError):
        validate_training_dates(["2026-09-20"], guard)
    with pytest.raises(ValueError):
        validate_training_dates([], guard)


def test_replay_scope_excludes_only_rtds_dependent_checks_on_1128():
    full = replay_scope("2026-09-15", rtds_archive_active=True)
    assert full.mode == "full"
    assert full.excluded_checks == ()
    clob_only = replay_scope("2026-11-28", rtds_archive_active=False)
    assert clob_only.mode == "clob_only"
    assert clob_only.excluded_checks == ("rtds_dependent",)
    assert clob_only.clob_active is True
    assert clob_only.settlement_active is False
    with pytest.raises(ValueError):
        replay_scope("2026-09-15", rtds_archive_active=False)
    with pytest.raises(ValueError):
        replay_scope("2026-09-20", rtds_archive_active=True)


def test_cached_gamma_event_is_strict_and_epoch_keyed(tmp_path):
    epoch = 1789434000
    event = {"slug": f"btc-updown-5m-{epoch}", "markets": []}
    path = tmp_path / f"{epoch}.json"
    path.write_text(json.dumps(event), encoding="utf-8")
    assert load_cached_gamma_event(tmp_path, epoch) == event
    with pytest.raises(FileNotFoundError):
        load_cached_gamma_event(tmp_path, epoch + 300)
    path.write_text(json.dumps({"slug": "wrong"}), encoding="utf-8")
    with pytest.raises(ValueError):
        load_cached_gamma_event(tmp_path, epoch)
    path.write_text("not json", encoding="utf-8")
    with pytest.raises(ValueError):
        load_cached_gamma_event(tmp_path, epoch)
