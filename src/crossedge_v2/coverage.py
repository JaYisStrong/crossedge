"""Daily data coverage and integrity report for the Phase 1 recorder.

Reports count canonical Parquet events, raw archive files/lines, feed gaps,
ingest rejections, and clock-offset checks for one UTC date. Reports are
refused before any path is created when the requested date is inside the
sealed holdout range.
"""

from __future__ import annotations

import json
import os
import re
import uuid
from collections import Counter
from datetime import date as date_cls, datetime, time as time_cls, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from .archives import DEFAULT_DATASET, ArchiveError, inspect_gzip_archive
from .config import StoragePaths, storage_paths
from .holdout import HoldoutGuard
from .timeutil import format_utc, now_utc, parse_utc

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _validate_date(value: Any) -> str:
    if not isinstance(value, str) or not _DATE_RE.fullmatch(value):
        raise ValueError(f"invalid coverage date (expected YYYY-MM-DD): {value!r}")
    parsed = date_cls.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError(f"invalid coverage date {value!r}")
    return value


def _day_bounds(day: str) -> tuple[datetime, datetime]:
    parsed = date_cls.fromisoformat(day)
    start = datetime.combine(parsed, time_cls.min, tzinfo=timezone.utc)
    return start, start + timedelta(days=1)


def _increment(counter: Counter, key: Any) -> None:
    key = "unknown" if key is None or key == "" else str(key)
    counter[key] += 1


def _summarize_raw_archive(paths: StoragePaths, guard: HoldoutGuard,
                           day: str) -> dict[str, Any]:
    guard.require_allowed(day)  # fail closed before touching raw paths
    summary: dict[str, Any] = {
        "file_count": 0,
        "bytes": 0,
        "lines": 0,
        "corrupt_file_count": 0,
        "by_source": {},
        "errors": [],
    }
    day_dir = paths.raw / f"date={day}"
    if not day_dir.exists():
        return summary
    for source_dir in sorted(day_dir.glob("source=*")):
        source = source_dir.name.split("=", 1)[-1]
        source_summary = summary["by_source"].setdefault(
            source, {"files": 0, "bytes": 0, "lines": 0})
        for path in sorted(source_dir.glob("*.jsonl.gz")):
            summary["file_count"] += 1
            source_summary["files"] += 1
            try:
                size = path.stat().st_size
            except OSError as exc:
                summary["corrupt_file_count"] += 1
                summary["errors"].append({
                    "path": path.relative_to(paths.data_root).as_posix(),
                    "error": f"stat failed: {exc}",
                })
                continue
            summary["bytes"] += size
            source_summary["bytes"] += size
            try:
                info = inspect_gzip_archive(path)
            except ArchiveError as exc:
                summary["corrupt_file_count"] += 1
                summary["errors"].append({
                    "path": path.relative_to(paths.data_root).as_posix(),
                    "error": str(exc),
                })
                continue
            summary["lines"] += info.lines
            source_summary["lines"] += info.lines
    return summary


def build_daily_coverage(
    paths: StoragePaths,
    guard: HoldoutGuard,
    date: str,
    *,
    sqlite_store: Any,
    parquet_store: Any,
    now: Callable[[], Any] = now_utc,
) -> dict[str, Any]:
    """Build a JSON-serializable daily coverage report without writing files."""
    day = _validate_date(date)
    guard.require_allowed(day)  # fail closed before any read/query
    generated_at = parse_utc(now(), field="now")
    day_start, day_end = _day_bounds(day)
    start_text = format_utc(day_start)
    end_text = format_utc(day_end)

    rows = parquet_store.read_rows(date=day)
    by_source: Counter = Counter()
    by_channel: Counter = Counter()
    by_status: Counter = Counter()
    flag_counts: Counter = Counter()
    flagged_events = 0
    for row in rows:
        _increment(by_source, row.get("source"))
        _increment(by_channel, row.get("channel"))
        _increment(by_status, row.get("data_quality_status"))
        flags = row.get("quality_flags") or []
        if flags:
            flagged_events += 1
        for flag in flags:
            _increment(flag_counts, flag)

    gap_rows = sqlite_store.query(
        "SELECT source, kind, detail, received_timestamp FROM feed_gaps "
        "WHERE received_timestamp >= ? AND received_timestamp < ? ORDER BY id",
        (start_text, end_text),
    )
    gap_by_source: Counter = Counter()
    gap_by_kind: Counter = Counter()
    for row in gap_rows:
        _increment(gap_by_source, row["source"])
        _increment(gap_by_kind, row["kind"])

    rejection_rows = sqlite_store.query(
        "SELECT source, channel, reason, received_timestamp "
        "FROM ingest_rejections WHERE received_timestamp >= ? "
        "AND received_timestamp < ? ORDER BY id",
        (start_text, end_text),
    )
    rejection_by_source: Counter = Counter()
    rejection_by_reason: Counter = Counter()
    for row in rejection_rows:
        _increment(rejection_by_source, row["source"])
        _increment(rejection_by_reason, row["reason"])

    clock_rows = sqlite_store.query(
        "SELECT checked_at, server, offset_ms, round_trip_ms, threshold_ms, "
        "exceeds_threshold, reachable, error FROM clock_offsets "
        "WHERE checked_at >= ? AND checked_at < ? ORDER BY id",
        (start_text, end_text),
    )
    reachable = 0
    unreachable = 0
    exceeds = 0
    absolute_offsets: list[float] = []
    last_checked: str | None = None
    for row in clock_rows:
        checked = row["checked_at"]
        if last_checked is None or str(checked) > last_checked:
            last_checked = str(checked)
        if int(row["reachable"] or 0) == 1:
            reachable += 1
            if row["offset_ms"] is not None:
                absolute_offsets.append(abs(float(row["offset_ms"])))
        else:
            unreachable += 1
        if int(row["exceeds_threshold"] or 0) == 1:
            exceeds += 1

    raw_summary = _summarize_raw_archive(paths, guard, day)

    if raw_summary["errors"] or unreachable or exceeds:
        status = "degraded"
    elif (len(rows) == 0 and raw_summary["file_count"] == 0
          and len(gap_rows) == 0 and len(rejection_rows) == 0):
        status = "no_data"
    elif gap_rows or rejection_rows or flagged_events:
        status = "warning"
    else:
        status = "ok"

    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "daily_coverage",
        "software_version": "2.0.0-phase1",
        "dataset": DEFAULT_DATASET,
        "date": day,
        "generated_at": format_utc(generated_at),
        "status": status,
        "event_counts": {
            "total": len(rows),
            "flagged": flagged_events,
            "by_source": dict(sorted(by_source.items())),
            "by_channel": dict(sorted(by_channel.items())),
            "by_quality_status": dict(sorted(by_status.items())),
        },
        "quality_flag_counts": dict(sorted(flag_counts.items())),
        "feed_gaps": {
            "total": len(gap_rows),
            "by_source": dict(sorted(gap_by_source.items())),
            "by_kind": dict(sorted(gap_by_kind.items())),
        },
        "ingest_rejections": {
            "total": len(rejection_rows),
            "by_source": dict(sorted(rejection_by_source.items())),
            "by_reason": dict(sorted(rejection_by_reason.items())),
        },
        "clock_offsets": {
            "checks": len(clock_rows),
            "reachable": reachable,
            "unreachable": unreachable,
            "exceeds_threshold": exceeds,
            "max_abs_offset_ms": max(absolute_offsets) if absolute_offsets else None,
            "last_checked_at": last_checked,
        },
        "raw_archive": raw_summary,
        "limitations": [
            "Phase 1 coverage counts stored public events only; no probabilities, "
            "fills, PnL, model statistics, or holdout data are computed.",
            "Raw archive line counts require decompressing each hourly gzip file.",
        ],
    }
    return report


def render_coverage_markdown(report: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append(f"# CrossEdge v2 daily coverage — {report['date']}")
    lines.append("")
    lines.append(f"- Status: **{report['status']}**")
    lines.append(f"- Generated at: `{report['generated_at']}`")
    lines.append(f"- Scope: public paper-only data recorder (Phase 1); no holdout data.")
    lines.append("")
    lines.append("## Canonical Parquet events")
    ev = report["event_counts"]
    lines.append(f"- Total: {ev['total']} (flagged: {ev['flagged']})")
    lines.append(f"- By source: `{json.dumps(ev['by_source'], sort_keys=True)}`")
    lines.append(f"- By channel: `{json.dumps(ev['by_channel'], sort_keys=True)}`")
    lines.append(
        f"- By quality status: `{json.dumps(ev['by_quality_status'], sort_keys=True)}`")
    lines.append(
        f"- Quality flags: `{json.dumps(report['quality_flag_counts'], sort_keys=True)}`")
    lines.append("")
    lines.append("## Raw archive")
    raw = report["raw_archive"]
    lines.append(
        f"- Files: {raw['file_count']} (corrupt: {raw['corrupt_file_count']}), "
        f"lines: {raw['lines']}, compressed bytes: {raw['bytes']}")
    for source, counts in sorted(raw["by_source"].items()):
        lines.append(
            f"  - {source}: {counts['files']} files, {counts['lines']} lines, "
            f"{counts['bytes']} bytes")
    if raw["errors"]:
        lines.append(f"- Raw archive errors: {len(raw['errors'])}")
    lines.append("")
    lines.append("## Gaps and rejections")
    gaps = report["feed_gaps"]
    rej = report["ingest_rejections"]
    lines.append(
        f"- Feed gaps: {gaps['total']} by_kind=`{json.dumps(gaps['by_kind'], sort_keys=True)}` "
        f"by_source=`{json.dumps(gaps['by_source'], sort_keys=True)}`")
    lines.append(
        f"- Ingest rejections: {rej['total']} by_reason=`{json.dumps(rej['by_reason'], sort_keys=True)}` "
        f"by_source=`{json.dumps(rej['by_source'], sort_keys=True)}`")
    lines.append("")
    lines.append("## Clock offsets (NTP)")
    clock = report["clock_offsets"]
    lines.append(
        f"- Checks: {clock['checks']}, reachable: {clock['reachable']}, "
        f"unreachable: {clock['unreachable']}, exceeds threshold: "
        f"{clock['exceeds_threshold']}")
    lines.append(
        f"- Max absolute offset: {clock['max_abs_offset_ms']} ms; "
        f"last checked: `{clock['last_checked_at']}`")
    lines.append("")
    lines.append("## Limitations")
    for item in report["limitations"]:
        lines.append(f"- {item}")
    lines.append("")
    return "\n".join(lines)


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.parent / f".{path.name}.{uuid.uuid4().hex}.tmp"
    try:
        temp.write_text(text, encoding="utf-8")
        os.replace(temp, path)
    except Exception:
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def write_daily_coverage_report(
    paths: StoragePaths,
    guard: HoldoutGuard,
    date: str,
    *,
    sqlite_store: Any,
    parquet_store: Any,
    now: Callable[[], Any] = now_utc,
) -> dict[str, Any]:
    """Build and atomically write JSON + Markdown daily coverage reports."""
    day = _validate_date(date)
    guard.require_allowed(day)  # refuse before any report directory is created
    report = build_daily_coverage(
        paths, guard, day, sqlite_store=sqlite_store,
        parquet_store=parquet_store, now=now)
    guard.require_allowed(day)
    json_text = json.dumps(report, indent=2, sort_keys=True) + "\n"
    markdown_text = render_coverage_markdown(report)
    _atomic_write_text(paths.reports / f"coverage_{day}.json", json_text)
    _atomic_write_text(paths.reports / f"coverage_{day}.md", markdown_text)
    return report


def main(argv: list[str] | None = None) -> int:
    import argparse

    from .config import load_config
    from .storage import ParquetEventStore, SQLiteStore

    parser = argparse.ArgumentParser(
        description="Generate a CrossEdge v2 daily coverage report (paper-only).")
    parser.add_argument("--config", default="config/v2/recorder.json")
    parser.add_argument("--date", default=None,
                        help="UTC date YYYY-MM-DD (default: today UTC)")
    args = parser.parse_args(argv)
    config = load_config(args.config)
    paths = storage_paths(config.data_root)
    day = args.date or now_utc().date().isoformat()
    db = SQLiteStore(paths.sqlite, config.holdout, initialize=True)
    try:
        parquet = ParquetEventStore(paths.parquet, config.holdout,
                                    batch_size=config.parquet_batch_size)
        report = write_daily_coverage_report(
            paths, config.holdout, day, sqlite_store=db, parquet_store=parquet)
    finally:
        db.close()
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


__all__ = [
    "build_daily_coverage",
    "main",
    "render_coverage_markdown",
    "write_daily_coverage_report",
]

if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
