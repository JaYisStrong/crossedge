"""Verify book-delta replay against later snapshots (SPEC section 7.1).

Snapshots in the public recording are authoritative checkpoints. Between two
snapshots, ``price_changes`` must reproduce the next snapshot exactly when
applied with ``recorder.book.BookState``. Checkpoints that cross a collector
gap (reconnect or non-consecutive frame index) are skipped and counted, not
silently treated as failures or successes.
"""

from __future__ import annotations

import gzip
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from recorder.book import BookState, compare_books


def _received(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc).isoformat(
            timespec="milliseconds")
    return str(value)


def normalize_frame(frame: Any) -> tuple[Any, str | None]:
    """Unwrap a recorded frame to the original venue event and receive time.

    The polydata5 collector stores each venue frame as a JSON string in
    ``raw`` alongside ``recv_ts`` (epoch seconds). Older synthetic fixtures
    use ``message``/``payload`` and ISO receive times.
    """
    if isinstance(frame, list):
        return frame, None
    if isinstance(frame, dict):
        received = _received(frame.get("recv_ts") or frame.get("received_ts")
                             or frame.get("received_at") or frame.get("local_ts"))
        if "raw" in frame:
            raw = frame["raw"]
            if isinstance(raw, str):
                try:
                    return json.loads(raw), received
                except json.JSONDecodeError:
                    return raw, received
            return raw, received
        for key in ("message", "payload", "data", "msg"):
            if key in frame and isinstance(frame[key], (dict, list)):
                return frame[key], received
        return frame, received
    return frame, None


def iter_frames(path: str | Path) -> Iterable[tuple[Any, str | None, dict[str, Any]]]:
    """Yield (venue event, received_ts, collector metadata) for each frame."""
    path = Path(path)
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            outer = json.loads(line)
            event, received = normalize_frame(outer)
            meta = outer if isinstance(outer, dict) else {}
            yield event, received, meta


def frame_gap(previous: dict[str, Any], current: dict[str, Any]) -> bool:
    """True when the collector metadata shows frames were lost or reset."""
    if not previous:
        return False
    for key in ("conn_id", "reconnect_n", "hour_start"):
        if previous.get(key) != current.get(key):
            return True
    for key in ("conn_i", "frame_i"):
        before, after = previous.get(key), current.get(key)
        if isinstance(before, int) and isinstance(after, int) and after != before + 1:
            return True
    return False


def verify_replay(path: str | Path, asset_id: str | None = None) -> dict[str, Any]:
    snapshots: dict[str, dict[str, Any]] = {}
    pending: dict[str, list[dict[str, Any]]] = defaultdict(list)
    gap_active: dict[str, bool] = defaultdict(bool)
    checks: list[dict[str, Any]] = []
    previous_meta: dict[str, Any] = {}
    n_gaps = 0

    def checkpoint(snap: dict[str, Any]) -> None:
        asset = str(snap.get("asset_id", ""))
        if asset_id and asset != asset_id:
            return
        if asset in snapshots and not gap_active[asset]:
            replayed = BookState()
            replayed.apply_snapshot(snapshots[asset])
            replayed.apply_changes(pending[asset])
            result = compare_books(replayed, snap)
            checks.append({"asset_id": asset, **result,
                           "n_changes": len(pending[asset])})
        snapshots[asset] = snap
        pending[asset] = []
        gap_active[asset] = False

    for event, _received, meta in iter_frames(path):
        if frame_gap(previous_meta, meta):
            n_gaps += 1
            for asset in set(snapshots) | set(pending):
                gap_active[asset] = True
            pending.clear()
        if meta.get("conn_id") is not None or meta.get("frame_i") is not None:
            previous_meta = meta

        if isinstance(event, list):
            for snap in event:
                if isinstance(snap, dict) and "bids" in snap:
                    checkpoint(snap)
        elif isinstance(event, dict) and "bids" in event:
            checkpoint(event)
        elif isinstance(event, dict) and "price_changes" in event:
            for change in event["price_changes"]:
                asset = str(change.get("asset_id", ""))
                if asset_id and asset != asset_id:
                    continue
                pending[asset].append(change)

    matched = sum(1 for c in checks if c["matches"])
    return {
        "path": str(path), "n_checks": len(checks), "n_matched": matched,
        "n_gaps": n_gaps,
        "all_matched": bool(checks) and matched == len(checks),
        "checks": checks,
    }
