"""Full-day approved-date training replay (Phase 3 follow-up).

This module is paper-only.  It streams one approved training day's verified
CLOB archive, maintains the aggregate book, settles the day's 5-minute windows
from archived Chainlink RTDS observations, and captures a compact snapshot
record around every 60/30/10-second decision time:

* causal feature snapshot,
* two-sided top-of-book plus stored depth,
* the trades in the following maker-order lifetime,
* a one-second mid series for exact post-fill markouts.

The sealed holdout is checked before any archive path is opened.  On
``2026-11-28`` only CLOB checks are allowed; RTDS-dependent work is excluded.
"""

from __future__ import annotations

import bisect
import heapq
from collections import deque
import json
import math
import pickle
import time as time_module
from dataclasses import dataclass, field
from datetime import date as date_type, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from .features import FeatureConfig, FeatureSnapshot, FeatureTracker
from .holdout import HoldoutGuard
from .metadata import (
    FeeSchedule,
    MarketMetadata,
    MetadataConfig,
    load_metadata_config,
    parse_market_metadata,
)
from .replay import (
    ReplayBookState,
    audit_archive_availability,
    iter_clob_messages,
    iter_rtds_observations,
)
from .settlement import (
    ReferenceObservation,
    SettlementConfig,
    SettlementResult,
    load_settlement_config,
    settle_market,
)
from .storage import storage_paths
from .timeutil import format_utc

__all__ = [
    "BookView", "MarketWindow", "TradeTick", "SnapshotRecord", "DayRecords",
    "FullReplayConfig", "collect_day", "load_day_records",
    "collect_all_days", "load_full_configs",
]

_WINDOW_SECONDS = 300
_CHAINLINK = "chainlink_btc_usd"


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _day_start(date: str) -> datetime:
    return datetime.combine(
        date_type.fromisoformat(date), time(0, 0, 0), tzinfo=timezone.utc
    )


@dataclass(frozen=True)
class BookView:
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    last_update: datetime | None

    @property
    def best_bid(self) -> float | None:
        return self.bids[0][0] if self.bids else None

    @property
    def best_ask(self) -> float | None:
        return self.asks[0][0] if self.asks else None

    @property
    def bid_size(self) -> float:
        return self.bids[0][1] if self.bids else 0.0

    @property
    def ask_size(self) -> float:
        return self.asks[0][1] if self.asks else 0.0

    @property
    def midpoint(self) -> float | None:
        if self.best_bid is None or self.best_ask is None:
            return None
        return (self.best_bid + self.best_ask) / 2.0

    @property
    def two_sided(self) -> bool:
        return self.best_bid is not None and self.best_ask is not None

    def to_dict(self, levels: int = 10) -> dict[str, Any]:
        return {
            "bids": [list(x) for x in self.bids[:levels]],
            "asks": [list(x) for x in self.asks[:levels]],
            "last_update": format_utc(self.last_update) if self.last_update else None,
        }


@dataclass(frozen=True)
class MarketWindow:
    date: str
    epoch: int
    condition_id: str
    slug: str
    window_start: datetime
    close_timestamp: datetime
    up_token_id: str
    down_token_id: str
    tick_size: float
    min_order_size: float
    fee_schedule: FeeSchedule
    strike: float
    outcome: str
    settlement_status: str
    stratum: str
    verified: bool
    provisional_start_ref: bool
    equality_resolves_up: bool

    @property
    def window_id(self) -> str:
        return f"{self.date}-{self.epoch}"


@dataclass(frozen=True)
class TradeTick:
    offset_seconds: float
    token_id: str
    price: float
    size: float
    side: str | None


@dataclass(frozen=True)
class SnapshotRecord:
    date: str
    market: MarketWindow
    tau_seconds: float
    target: datetime
    feature: FeatureSnapshot
    up_book: BookView
    down_book: BookView
    trades_after: tuple[TradeTick, ...]
    mid_series: Mapping[str, tuple[tuple[float, float | None], ...]]

    @property
    def key(self) -> str:
        return f"{self.market.window_id}:{self.tau_seconds:g}"


@dataclass
class DayRecords:
    date: str
    mode: str
    excluded_checks: tuple[str, ...]
    records: list[SnapshotRecord]
    settlement: dict[str, Any]
    excluded_windows: list[dict[str, Any]]
    clob_messages: int
    crossed_books_at_end: int
    runtime_seconds: float

    def summary(self) -> dict[str, Any]:
        return {
            "date": self.date,
            "mode": self.mode,
            "excluded_checks": list(self.excluded_checks),
            "records": len(self.records),
            "clob_messages": self.clob_messages,
            "crossed_books_at_end": self.crossed_books_at_end,
            "runtime_seconds": self.runtime_seconds,
            **self.settlement,
        }


@dataclass(frozen=True)
class FullReplayConfig:
    dates: tuple[str, ...]
    snapshot_taus_seconds: tuple[float, ...] = (60.0, 30.0, 10.0)
    maker_lifetime_seconds: float = 30.0
    mid_series_seconds: float = 60.0
    mid_series_step_seconds: float = 1.0
    metadata_cache: str = "data/v2/metadata/gamma_events"
    records_dir: str = "data/v2/reports/phase3_full_records"
    output_path: str = "data/v2/reports/phase3_full_training_replay.json"
    report_path: str = "data/v2/reports/phase3_full_training_replay.md"
    max_clob_messages: int | None = None

    def __post_init__(self) -> None:
        dates = tuple(self.dates)
        if not dates:
            raise ValueError("dates must be nonempty")
        object.__setattr__(self, "dates", dates)
        taus = tuple(float(x) for x in self.snapshot_taus_seconds)
        if not taus or any(not math.isfinite(x) or x <= 0 for x in taus):
            raise ValueError("snapshot taus must be positive finite")
        object.__setattr__(self, "snapshot_taus_seconds", tuple(sorted(set(taus))))
        for name in ("maker_lifetime_seconds", "mid_series_seconds",
                     "mid_series_step_seconds"):
            if _finite(getattr(self, name), name) <= 0:
                raise ValueError(f"{name} must be positive")
        if self.mid_series_seconds < self.maker_lifetime_seconds:
            raise ValueError("mid series must cover the maker lifetime")
        for name in ("metadata_cache", "records_dir", "output_path", "report_path"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be nonempty")
        if self.max_clob_messages is not None:
            if isinstance(self.max_clob_messages, bool) \
                    or not isinstance(self.max_clob_messages, int) \
                    or self.max_clob_messages < 1:
                raise ValueError("max_clob_messages must be a positive integer")


def load_full_configs(repo_root: str | Path) -> dict[str, Any]:
    repo = Path(repo_root).resolve()
    feature_payload = json.loads(
        (repo / "config/v2/features.json").read_text(encoding="utf-8"))
    feature_payload["windows"] = tuple(feature_payload["windows"])
    return {
        "repo": repo,
        "paths": storage_paths(repo / "data/v2"),
        "guard": HoldoutGuard.load(repo / "config/holdout.json"),
        "metadata": load_metadata_config(repo / "config/v2/metadata.json"),
        "features": FeatureConfig(**feature_payload),
        "settlement": load_settlement_config(repo / "config/v2/settlement.json"),
    }


def _load_metadata_for_day(
    cache: Path, date: str, config: MetadataConfig,
) -> dict[int, MarketMetadata]:
    base = int(_day_start(date).timestamp())
    out: dict[int, MarketMetadata] = {}
    for index in range(288):
        epoch = base + index * _WINDOW_SECONDS
        path = cache / f"{epoch}.json"
        if not path.is_file():
            continue
        event = json.loads(path.read_text(encoding="utf-8"))
        metadata = parse_market_metadata(
            event,
            retrieved_at=datetime.fromtimestamp(
                path.stat().st_mtime, tz=timezone.utc),
            config=config,
        )
        out[epoch] = metadata
    return out


def _load_observations(
    path: Path, guard: HoldoutGuard, date: str, until: datetime,
) -> list[ReferenceObservation]:
    out: list[ReferenceObservation] = []
    for item in iter_rtds_observations(path, guard, date, channels=[_CHAINLINK]):
        if item.received_timestamp > until:
            break
        out.append(ReferenceObservation(
            source=item.channel,
            timestamp=item.payload_timestamp,
            value=item.value,
            received_timestamp=item.received_timestamp,
        ))
    return out


def _book_view(books: ReplayBookState, token: str,
               last_update: Mapping[str, datetime]) -> BookView:
    levels = books.levels(token)
    return BookView(
        tuple(levels["bids"].items()), tuple(levels["asks"].items()),
        last_update.get(token),
    )


def _touch_tokens(message: Any) -> list[str]:
    payload = message.payload
    if message.event_type == "book":
        asset = payload.get("asset_id")
        return [asset] if isinstance(asset, str) else []
    if message.event_type == "price_change":
        changes = payload.get("price_changes")
        if not isinstance(changes, list):
            return []
        return [
            change["asset_id"] for change in changes
            if isinstance(change, dict) and isinstance(change.get("asset_id"), str)
        ]
    if message.event_type in ("last_trade_price", "tick_size_change"):
        asset = payload.get("asset_id")
        return [asset] if isinstance(asset, str) else []
    return []


def _settle_day(
    metadata_by_epoch: Mapping[int, MarketMetadata],
    observations: Sequence[ReferenceObservation],
    settlement_config: SettlementConfig,
) -> dict[int, tuple[MarketMetadata, SettlementResult]]:
    ordered = sorted(observations, key=lambda item: item.timestamp)
    timestamps = [item.timestamp for item in ordered]
    settled: dict[int, tuple[MarketMetadata, SettlementResult]] = {}
    for epoch, metadata in sorted(metadata_by_epoch.items()):
        market = metadata.to_settlement_market()
        start = market.window_start - timedelta(seconds=60)
        end = market.close_timestamp
        left = bisect.bisect_left(timestamps, start)
        right = bisect.bisect_left(timestamps, end)
        result = settle_market(market, ordered[left:right], settlement_config)
        if result.status == "settled" and result.outcome is not None \
                and result.training_eligible and result.strike is not None:
            settled[epoch] = (metadata, result)
    return settled


def collect_day(
    repo_root: str | Path,
    date: str,
    config: FullReplayConfig,
) -> DayRecords:
    """Collect one approved day's snapshot records; no holdout path is touched."""
    from .training_replay import replay_scope, validate_training_dates

    started = time_module.time()
    runtime = load_full_configs(repo_root)
    repo = runtime["repo"]
    paths = runtime["paths"]
    guard = runtime["guard"]
    validate_training_dates([date], guard)
    audit = audit_archive_availability(paths, guard, [date])
    day_audit = audit.dates[0]
    scope = replay_scope(date, rtds_archive_active=day_audit.rtds_archive_active)
    archive_dir = paths.archives / "polydata5" / date
    clob_path = archive_dir / "BTC_clob.jsonl.gz"

    if scope.mode == "clob_only":
        books = ReplayBookState()
        messages = 0
        tokens: set[str] = set()
        for message in iter_clob_messages(clob_path, guard, date):
            books.apply(message)
            messages += 1
            tokens.update(_touch_tokens(message))
        crossed = 0
        for token in tokens:
            bid = books.best_bid(token)
            ask = books.best_ask(token)
            if bid is not None and ask is not None and bid >= ask:
                crossed += 1
        return DayRecords(
            date=date, mode=scope.mode,
            excluded_checks=scope.excluded_checks, records=[],
            settlement={
                "settlement_active": False,
                "rtds_dependent_checks": "excluded_missing_rtds_archive",
            },
            excluded_windows=[], clob_messages=messages,
            crossed_books_at_end=crossed,
            runtime_seconds=round(time_module.time() - started, 3),
        )

    day_start = _day_start(date)
    day_end = day_start + timedelta(days=1)
    metadata_by_epoch = _load_metadata_for_day(
        repo / config.metadata_cache, date, runtime["metadata"],
    )
    observations = _load_observations(
        archive_dir / "BTC_rtds.jsonl.gz", guard, date, day_end,
    )
    settled = _settle_day(metadata_by_epoch, observations, runtime["settlement"])

    windows: list[MarketWindow] = []
    excluded_windows: list[dict[str, Any]] = []
    for epoch, (metadata, result) in sorted(settled.items()):
        if not metadata.execution_verified or metadata.up_token_id is None \
                or metadata.down_token_id is None or metadata.tick_size is None \
                or metadata.min_order_size is None:
            excluded_windows.append({
                "epoch": epoch, "reason": "metadata_not_executable",
                "exclude_reasons": list(metadata.exclude_reasons),
            })
            continue
        windows.append(MarketWindow(
            date=date, epoch=epoch, condition_id=metadata.condition_id,
            slug=metadata.slug, window_start=result.window_start,
            close_timestamp=result.close_timestamp,
            up_token_id=metadata.up_token_id, down_token_id=metadata.down_token_id,
            tick_size=metadata.tick_size, min_order_size=metadata.min_order_size,
            fee_schedule=metadata.fee_schedule, strike=float(result.strike),
            outcome=str(result.outcome), settlement_status=result.status,
            stratum=result.stratum, verified=result.verified,
            provisional_start_ref=result.provisional_start_ref,
            equality_resolves_up=metadata.equality_resolves_up,
        ))
    windows.sort(key=lambda window: window.window_start)
    window_by_epoch = {window.epoch: window for window in windows}
    token_to_epoch: dict[str, int] = {}
    for epoch, metadata in metadata_by_epoch.items():
        if metadata.up_token_id:
            token_to_epoch[metadata.up_token_id] = epoch
        if metadata.down_token_id:
            token_to_epoch[metadata.down_token_id] = epoch
    all_tokens: set[str] = set(token_to_epoch)

    targets: list[tuple[datetime, int, float]] = []
    for window in windows:
        for tau in config.snapshot_taus_seconds:
            target = window.close_timestamp - timedelta(seconds=tau)
            if day_start <= target <= day_end:
                targets.append((target, window.epoch, tau))
    targets.sort()

    observations_by_received = sorted(
        observations, key=lambda item: item.received_timestamp
    )
    received_times = [item.received_timestamp for item in observations_by_received]
    tracker_state: dict[int, dict[str, Any]] = {}
    activation = sorted(windows, key=lambda window: window.window_start)
    activation_index = 0
    target_index = 0
    books = ReplayBookState()
    last_update: dict[str, datetime] = {}
    records_raw: list[dict[str, Any]] = []
    mid_heap: list[tuple[datetime, str, int, float]] = []
    trade_buffers: deque[dict[str, Any]] = deque()
    messages = 0
    skipped = 0

    def midpoint(token: str) -> float | None:
        bid = books.best_bid(token)
        ask = books.best_ask(token)
        return (bid + ask) / 2.0 if bid is not None and ask is not None else None

    def activate(now: datetime) -> None:
        nonlocal activation_index
        while activation_index < len(activation) \
                and activation[activation_index].window_start <= now:
            window = activation[activation_index]
            tracker = FeatureTracker(
                config=runtime["features"], market_id=window.condition_id,
                window_start=window.window_start,
                close_timestamp=window.close_timestamp,
                strike=window.strike,
                equality_resolves_up=window.equality_resolves_up,
                reference_role="settlement",
            )
            spot_index = bisect.bisect_left(
                received_times, window.window_start - timedelta(seconds=120))
            tracker_state[window.epoch] = {
                "tracker": tracker, "spot_index": spot_index,
                "window": window,
            }
            activation_index += 1

    def finish_target(target: datetime, epoch: int, tau: float) -> None:
        nonlocal skipped
        state = tracker_state.get(epoch)
        if state is None:
            return
        window: MarketWindow = state["window"]
        tracker: FeatureTracker = state["tracker"]
        spot_index = state["spot_index"]
        while spot_index < len(observations_by_received):
            item = observations_by_received[spot_index]
            if item.received_timestamp > target:
                break
            if item.timestamp >= window.window_start - timedelta(seconds=120) \
                    and item.timestamp <= target:
                tracker.add_spot(
                    item.timestamp, item.value, source=item.source,
                    received_timestamp=item.received_timestamp,
                )
            spot_index += 1
        state["spot_index"] = spot_index
        up_book = _book_view(books, window.up_token_id, last_update)
        down_book = _book_view(books, window.down_token_id, last_update)
        if not up_book.two_sided or not down_book.two_sided:
            skipped += 1
            return
        tracker.add_book(
            up_book.bids, up_book.asks,
            timestamp=up_book.last_update or target,
            received_timestamp=up_book.last_update or target,
        )
        feature = tracker.snapshot(target, token_id=window.up_token_id)
        index = len(records_raw)
        record = {
            "market": window, "tau": tau, "target": target,
            "feature": feature, "up_book": up_book, "down_book": down_book,
            "trades_after": [],
            "mid_series": {
                window.up_token_id: [(0.0, up_book.midpoint)],
                window.down_token_id: [(0.0, down_book.midpoint)],
            },
        }
        records_raw.append(record)
        offset = config.mid_series_step_seconds
        while offset <= config.mid_series_seconds + 1e-9:
            due = target + timedelta(seconds=offset)
            if due <= day_end:
                heapq.heappush(mid_heap, (due, window.up_token_id, index, offset))
                heapq.heappush(mid_heap, (due, window.down_token_id, index, offset))
            offset += config.mid_series_step_seconds
        trade_buffers.append({
            "start": target,
            "end": target + timedelta(seconds=config.maker_lifetime_seconds),
            "index": index,
            "tokens": (window.up_token_id, window.down_token_id),
        })

    for message in iter_clob_messages(clob_path, guard, date):
        timestamp = message.received_timestamp
        while mid_heap and mid_heap[0][0] < timestamp:
            due, token, index, offset = heapq.heappop(mid_heap)
            records_raw[index]["mid_series"][token].append(
                (offset, midpoint(token))
            )
        while target_index < len(targets) and targets[target_index][0] < timestamp:
            finish_target(*targets[target_index])
            target_index += 1
        activate(timestamp)
        books.apply(message)
        messages += 1
        for token in _touch_tokens(message):
            last_update[token] = timestamp
        if message.event_type == "last_trade_price":
            payload = message.payload
            asset = payload.get("asset_id")
            try:
                price = float(payload.get("price"))
                size = float(payload.get("size") or 0.0)
            except (TypeError, ValueError):
                price = size = 0.0
            side = payload.get("side")
            side = side.upper() if isinstance(side, str) else None
            while trade_buffers and trade_buffers[0]["end"] < timestamp:
                trade_buffers.popleft()
            if isinstance(asset, str) and size > 0.0 and 0.0 <= price <= 1.0:
                for buffer in trade_buffers:
                    if buffer["start"] < timestamp <= buffer["end"] \
                            and asset in buffer["tokens"]:
                        records_raw[buffer["index"]]["trades_after"].append(
                            TradeTick(
                                (timestamp - buffer["start"]).total_seconds(),
                                asset, price, size, side,
                            )
                        )
                epoch = token_to_epoch.get(asset)
                state = tracker_state.get(epoch) if epoch is not None else None
                if state is not None:
                    window = state["window"]
                    if window.window_start <= timestamp < window.close_timestamp \
                            and asset == window.up_token_id:
                        state["tracker"].add_trade(
                            timestamp, price, size, side=side, token_id=asset,
                        )
        if config.max_clob_messages is not None \
                and messages >= config.max_clob_messages:
            break

    while target_index < len(targets):
        finish_target(*targets[target_index])
        target_index += 1
    while mid_heap:
        due, token, index, offset = heapq.heappop(mid_heap)
        records_raw[index]["mid_series"][token].append((offset, midpoint(token)))

    records = [
        SnapshotRecord(
            date=date,
            market=raw["market"],
            tau_seconds=raw["tau"],
            target=raw["target"],
            feature=raw["feature"],
            up_book=raw["up_book"],
            down_book=raw["down_book"],
            trades_after=tuple(sorted(raw["trades_after"],
                                      key=lambda tick: (tick.offset_seconds,
                                                        tick.token_id))),
            mid_series={
                token: tuple(sorted(values, key=lambda item: item[0]))
                for token, values in raw["mid_series"].items()
            },
        )
        for raw in records_raw
    ]
    crossed = 0
    for token in all_tokens:
        bid = books.best_bid(token)
        ask = books.best_ask(token)
        if bid is not None and ask is not None and bid >= ask:
            crossed += 1
    strata: dict[str, int] = {}
    for window in windows:
        strata[window.stratum] = strata.get(window.stratum, 0) + 1
    return DayRecords(
        date=date,
        mode=scope.mode,
        excluded_checks=scope.excluded_checks,
        records=records,
        settlement={
            "settlement_active": True,
            "metadata_windows": len(metadata_by_epoch),
            "settled_windows": len(windows),
            "excluded_windows": len(excluded_windows),
            "strata": strata,
            "observations": len(observations),
            "snapshots_skipped_no_two_sided_book": skipped,
        },
        excluded_windows=excluded_windows,
        clob_messages=messages,
        crossed_books_at_end=crossed,
        runtime_seconds=round(time_module.time() - started, 3),
    )


def _collect_day_to_file(
    repo_root: str, date: str, config: FullReplayConfig,
) -> dict[str, Any]:
    day = collect_day(repo_root, date, config)
    directory = Path(repo_root).resolve() / config.records_dir
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{date}.pkl"
    with path.open("wb") as handle:
        pickle.dump(day, handle, protocol=pickle.HIGHEST_PROTOCOL)
    summary = day.summary()
    summary["records_path"] = str(path)
    (directory / f"{date}.summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return summary


def collect_all_days(
    repo_root: str | Path,
    config: FullReplayConfig,
    *,
    max_workers: int = 5,
) -> dict[str, dict[str, Any]]:
    """Collect each approved day in its own process, returning summaries."""
    from concurrent.futures import ProcessPoolExecutor, as_completed

    from .training_replay import validate_training_dates

    repo = Path(repo_root).resolve()
    guard = HoldoutGuard.load(repo / "config/holdout.json")
    dates = validate_training_dates(config.dates, guard)
    if max_workers < 1:
        raise ValueError("max_workers must be >= 1")
    if len(dates) == 1:
        return {dates[0]: _collect_day_to_file(str(repo), dates[0], config)}
    summaries: dict[str, dict[str, Any]] = {}
    with ProcessPoolExecutor(max_workers=min(max_workers, len(dates))) as pool:
        futures = {
            pool.submit(_collect_day_to_file, str(repo), date, config): date
            for date in dates
        }
        for future in as_completed(futures):
            date = futures[future]
            summaries[date] = future.result()
    return {date: summaries[date] for date in dates}


def load_day_records(
    repo_root: str | Path, config: FullReplayConfig, date: str,
) -> DayRecords:
    path = Path(repo_root).resolve() / config.records_dir / f"{date}.pkl"
    if not path.is_file():
        raise FileNotFoundError(f"day records are missing: {path}")
    with path.open("rb") as handle:
        day = pickle.load(handle)
    if not isinstance(day, DayRecords) or day.date != date:
        raise ValueError("day records file is invalid")
    return day
