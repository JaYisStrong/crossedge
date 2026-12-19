"""Bounded Phase 3 training-date replay and evaluation.

Only the six approved non-holdout dates are accepted.  The sealed holdout is
checked by :class:`HoldoutGuard` before any archive path is opened.  On
``2026-11-28`` the verified CLOB archive exists but the RTDS archive does not,
so only CLOB book checks run and every RTDS-dependent check is explicitly
excluded.  On ``2026-09-15..19`` cached public Gamma metadata maps tokens to
Up/Down and archived Chainlink RTDS observations settle the 5-minute windows.

This runner is deliberately bounded to a short sample window per date (default
01:00-01:10 UTC, two markets, snapshots at 60/30/10 seconds remaining).  It is a
pipeline validation on real approved data, not a headline edge estimate: with
no calibration sample the engines' gates correctly produce NO_TRADE, so the
evaluator's verdict is expected to be INSUFFICIENT_EVIDENCE.

Paper-only: no orders, signing, wallets, credentials, authenticated endpoints,
or live fallback exist here.  Public spot-TWAP proxy shadow input is not used
because these archives contain no Binance/Coinbase public spot stream.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import math
import re
import time as time_module
from dataclasses import dataclass, field
from datetime import date as date_type, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

from .broker import BrokerConfig, PaperBroker, load_broker_config
from .decisions import MarketQuotes, TokenQuote
from .engine_a import EngineA, EngineAConfig, load_engine_a_config
from .engine_b import EngineB, EngineBConfig, load_engine_b_config
from .evaluator import (
    Conditions,
    EngineRun,
    EvalPrediction,
    EvaluationConfig,
    evaluate_engines,
    load_evaluation_config,
)
from .features import FeatureConfig, FeatureTracker, load_feature_config
from .holdout import HoldoutGuard
from .metadata import (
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
from .timeutil import format_utc, parse_utc

__all__ = [
    "APPROVED_TRAINING_DATES", "ReplayScope", "replay_scope",
    "validate_training_dates", "load_cached_gamma_event", "TrainingReplayConfig",
    "run_training_replay",
]

APPROVED_TRAINING_DATES = (
    "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18",
    "2026-09-19", "2026-11-28",
)
_CLOB_ONLY_DATE = "2026-11-28"
_WINDOW_SECONDS = 300
_CHAINLINK = "chainlink_btc_usd"


@dataclass(frozen=True)
class ReplayScope:
    date: str
    mode: str
    excluded_checks: tuple[str, ...]
    clob_active: bool
    settlement_active: bool


def replay_scope(date: str, *, rtds_archive_active: bool) -> ReplayScope:
    """Resolve the approved scope, excluding only RTDS checks on 2026-11-28."""
    if date not in APPROVED_TRAINING_DATES:
        raise ValueError(f"date is not an approved training date: {date!r}")
    if not isinstance(rtds_archive_active, bool):
        raise ValueError("rtds_archive_active must be boolean")
    if date == _CLOB_ONLY_DATE:
        if rtds_archive_active:
            raise ValueError(
                "2026-11-28 is CLOB-only; RTDS-dependent checks must be excluded"
            )
        return ReplayScope(date, "clob_only", ("rtds_dependent",), True, False)
    if not rtds_archive_active:
        raise ValueError("RTDS archive is required for settlement on this date")
    return ReplayScope(date, "full", (), True, True)


def validate_training_dates(
    dates: Iterable[str], guard: HoldoutGuard,
) -> tuple[str, ...]:
    """Normalize dates, fail closed on holdout, and reject unapproved dates."""
    if not isinstance(guard, HoldoutGuard):
        raise ValueError("guard must be HoldoutGuard")
    if isinstance(dates, (str, bytes)):
        raise ValueError("dates must be an iterable of ISO date strings")
    raw = list(dates)
    if not raw:
        raise ValueError("dates must be nonempty")
    normalized: list[str] = []
    for value in raw:
        if not isinstance(value, str):
            raise ValueError("dates must be ISO date strings")
        try:
            parsed = date_type.fromisoformat(value).isoformat()
        except ValueError as exc:
            raise ValueError(f"invalid date: {value!r}") from exc
        # The holdout guard runs before the approved-set check so a sealed
        # date always fails closed with PermissionError.
        guard.require_allowed(parsed)
        if parsed not in APPROVED_TRAINING_DATES:
            raise ValueError(
                f"date is outside the approved Phase 3 training set: {parsed}"
            )
        normalized.append(parsed)
    return tuple(dict.fromkeys(normalized))


def load_cached_gamma_event(cache_dir: str | Path, epoch: int) -> dict[str, Any]:
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch <= 0:
        raise ValueError("epoch must be a positive integer")
    path = Path(cache_dir) / f"{epoch}.json"
    if not path.is_file():
        raise FileNotFoundError(f"cached Gamma event is missing: {path}")
    try:
        event = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"cached Gamma event is invalid JSON: {path}") from exc
    if not isinstance(event, dict):
        raise ValueError("cached Gamma event must be a JSON object")
    expected = f"btc-updown-5m-{epoch}"
    if event.get("slug") != expected:
        raise ValueError(f"cached Gamma event slug must be {expected!r}")
    return event


@dataclass(frozen=True)
class TrainingReplayConfig:
    dates: tuple[str, ...] = APPROVED_TRAINING_DATES
    start_clock: str = "01:00:00"
    end_clock: str = "01:10:00"
    snapshot_taus_seconds: tuple[float, ...] = (60.0, 30.0, 10.0)
    metadata_cache: str = "data/v2/metadata/gamma_events"
    output_path: str = "data/v2/reports/phase3_training_replay.json"
    max_clob_messages: int | None = None

    def __post_init__(self) -> None:
        dates = tuple(self.dates)
        if not dates:
            raise ValueError("dates must be nonempty")
        object.__setattr__(self, "dates", dates)
        for clock in (self.start_clock, self.end_clock):
            if not isinstance(clock, str):
                raise ValueError("clock values must be strings")
            try:
                time.fromisoformat(clock)
            except ValueError as exc:
                raise ValueError(f"invalid clock: {clock!r}") from exc
        start = time.fromisoformat(self.start_clock)
        end = time.fromisoformat(self.end_clock)
        if end <= start:
            raise ValueError("end_clock must follow start_clock")
        taus = tuple(float(tau) for tau in self.snapshot_taus_seconds)
        if not taus or any(not math.isfinite(tau) or tau <= 0.0 for tau in taus):
            raise ValueError("snapshot taus must be positive finite seconds")
        object.__setattr__(self, "snapshot_taus_seconds", tuple(sorted(set(taus))))
        for name in ("metadata_cache", "output_path"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be nonempty")
        if self.max_clob_messages is not None:
            if isinstance(self.max_clob_messages, bool) \
                    or not isinstance(self.max_clob_messages, int) \
                    or self.max_clob_messages < 1:
                raise ValueError("max_clob_messages must be a positive integer")


@dataclass(frozen=True)
class _BookView:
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
    def crossed(self) -> bool:
        bid = self.best_bid
        ask = self.best_ask
        return bid is not None and ask is not None and bid >= ask


@dataclass
class _ClobStream:
    messages: int
    books_at: dict[datetime, dict[str, _BookView]]
    trades: list[tuple[datetime, str, float, float, str | None]]
    tokens_seen: set[str]
    markets_seen: set[str]
    last_update: dict[str, datetime]


def _stream_clob_range(
    path: str | Path,
    guard: HoldoutGuard,
    date: str,
    *,
    start: datetime,
    end: datetime,
    tokens: set[str],
    targets: Sequence[datetime],
    max_messages: int | None = None,
) -> _ClobStream:
    books = ReplayBookState()
    ordered_targets = sorted(set(targets))
    target_index = 0
    books_at: dict[datetime, dict[str, _BookView]] = {}
    trades: list[tuple[datetime, str, float, float, str | None]] = []
    tokens_seen: set[str] = set()
    markets_seen: set[str] = set()
    last_update: dict[str, datetime] = {}
    messages = 0

    def capture(target: datetime) -> None:
        snapshot: dict[str, _BookView] = {}
        # In CLOB-only mode no token set is known up front; capture every
        # token seen so far so crossed-book checks are not vacuous.
        for token in (tokens if tokens else tokens_seen):
            levels = books.levels(token)
            snapshot[token] = _BookView(
                tuple(levels["bids"].items()), tuple(levels["asks"].items()),
                last_update.get(token),
            )
        books_at[target] = snapshot

    for message in iter_clob_messages(
        path, guard, date, start_timestamp=start, end_timestamp=end,
    ):
        timestamp = message.received_timestamp
        while target_index < len(ordered_targets) \
                and ordered_targets[target_index] < timestamp:
            capture(ordered_targets[target_index])
            target_index += 1
        books.apply(message)
        messages += 1
        payload = message.payload
        market = payload.get("market")
        if isinstance(market, str) and market:
            markets_seen.add(market)
        touched: list[str] = []
        if message.event_type == "book":
            asset = payload.get("asset_id")
            if isinstance(asset, str):
                touched.append(asset)
        elif message.event_type == "price_change":
            changes = payload.get("price_changes")
            if isinstance(changes, list):
                for change in changes:
                    if isinstance(change, dict) and isinstance(
                        change.get("asset_id"), str
                    ):
                        touched.append(change["asset_id"])
        elif message.event_type == "last_trade_price":
            asset = payload.get("asset_id")
            if isinstance(asset, str):
                touched.append(asset)
                if asset in tokens:
                    price = payload.get("price")
                    size = payload.get("size")
                    try:
                        price_v = float(price)
                        size_v = float(size) if size is not None else 0.0
                    except (TypeError, ValueError):
                        price_v = size_v = 0.0
                    side = payload.get("side")
                    if size_v > 0.0 and 0.0 <= price_v <= 1.0:
                        trades.append((
                            timestamp, asset, price_v, size_v,
                            side.upper() if isinstance(side, str) else None,
                        ))
        for token in touched:
            tokens_seen.add(token)
            last_update[token] = timestamp
        if max_messages is not None and messages >= max_messages:
            break
    while target_index < len(ordered_targets):
        if ordered_targets[target_index] <= end:
            capture(ordered_targets[target_index])
        target_index += 1
    return _ClobStream(messages, books_at, trades, tokens_seen, markets_seen,
                       last_update)


def _load_chainlink_observations(
    path: str | Path, guard: HoldoutGuard, date: str, until: datetime,
) -> list[ReferenceObservation]:
    observations: list[ReferenceObservation] = []
    for item in iter_rtds_observations(
        path, guard, date, channels=[_CHAINLINK],
    ):
        if item.received_timestamp > until:
            break
        observations.append(ReferenceObservation(
            source=item.channel,
            timestamp=item.payload_timestamp,
            value=item.value,
            received_timestamp=item.received_timestamp,
        ))
    return observations


def _day_bounds(date: str, start_clock: str, end_clock: str) -> tuple[datetime, datetime]:
    day = date_type.fromisoformat(date)
    start_time = time.fromisoformat(start_clock)
    end_time = time.fromisoformat(end_clock)
    start = datetime.combine(day, start_time, tzinfo=timezone.utc)
    end = datetime.combine(day, end_time, tzinfo=timezone.utc)
    return start, end


def _window_epochs(start: datetime, end: datetime) -> list[int]:
    epoch = int(math.floor(start.timestamp() / _WINDOW_SECONDS)) * _WINDOW_SECONDS
    epochs: list[int] = []
    while epoch < int(end.timestamp()):
        if epoch + _WINDOW_SECONDS > int(start.timestamp()):
            epochs.append(epoch)
        epoch += _WINDOW_SECONDS
    return epochs


def _metadata_retrieved_at(path: Path) -> datetime:
    return datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)


def run_training_replay(
    repo_root: str | Path,
    *,
    config: TrainingReplayConfig | None = None,
) -> dict[str, Any]:
    """Run the bounded approved-date replay and write JSON + Markdown reports."""
    cfg = config if config is not None else TrainingReplayConfig()
    if not isinstance(cfg, TrainingReplayConfig):
        raise ValueError("config must be TrainingReplayConfig")
    repo = Path(repo_root).resolve()
    started = datetime.now(timezone.utc)
    monotonic_start = time_module.time()
    paths = storage_paths(repo / "data/v2")
    holdout_path = repo / "config" / "holdout.json"
    guard = HoldoutGuard.load(holdout_path)
    dates = validate_training_dates(cfg.dates, guard)

    audit = audit_archive_availability(
        paths, guard, dates, generated_at=started,
    )
    audit_by_date = {day.date: day for day in audit.dates}

    settlement_config = load_settlement_config(repo / "config/v2/settlement.json")
    metadata_config = load_metadata_config(repo / "config/v2/metadata.json")
    feature_config = load_feature_config(repo / "config/v2/features.json")
    broker_config = load_broker_config(repo / "config/v2/broker.json")
    engine_a_config = load_engine_a_config(repo / "config/v2/engine_a.json")
    engine_b_config = load_engine_b_config(repo / "config/v2/engine_b.json")
    evaluation_config = load_evaluation_config(repo / "config/v2/evaluator.json")
    metadata_cache = repo / cfg.metadata_cache

    all_windows: dict[str, str] = {}
    predictions: dict[str, list[EvalPrediction]] = {"A": [], "B": []}
    per_date: dict[str, Any] = {}
    skipped_snapshots: list[dict[str, Any]] = []

    for date in dates:
        start, end = _day_bounds(date, cfg.start_clock, cfg.end_clock)
        day_audit = audit_by_date[date]
        scope = replay_scope(date, rtds_archive_active=day_audit.rtds_archive_active)
        archive_dir = paths.archives / "polydata5" / date
        clob_path = archive_dir / "BTC_clob.jsonl.gz"
        rtds_path = archive_dir / "BTC_rtds.jsonl.gz"

        if scope.mode == "clob_only":
            stream = _stream_clob_range(
                clob_path, guard, date, start=start, end=end,
                tokens=set(), targets=(end,),
                max_messages=cfg.max_clob_messages,
            )
            final_books = stream.books_at.get(end, {})
            per_date[date] = {
                "date": date,
                "mode": scope.mode,
                "excluded_checks": list(scope.excluded_checks),
                "clob_active": scope.clob_active,
                "settlement_active": scope.settlement_active,
                "clob_messages": stream.messages,
                "tokens_seen": len(stream.tokens_seen),
                "markets_seen": len(stream.markets_seen),
                "crossed_books_at_end": sum(
                    1 for book in final_books.values() if book.crossed
                ),
                "rtds_dependent_checks": "excluded_missing_rtds_archive",
                "engine_decisions": "not_run_rtds_dependent",
                "notes": (
                    "Only CLOB-dependent checks run on 2026-11-28; "
                    "RTDS-dependent checks are excluded."
                ),
            }
            continue

        epochs = _window_epochs(start, end)
        metadata_by_epoch: dict[int, MarketMetadata] = {}
        excluded_windows: list[dict[str, Any]] = []
        for epoch in epochs:
            try:
                event = load_cached_gamma_event(metadata_cache, epoch)
            except FileNotFoundError:
                excluded_windows.append({"epoch": epoch, "reason": "metadata_missing"})
                continue
            cache_path = metadata_cache / f"{epoch}.json"
            metadata = parse_market_metadata(
                event, retrieved_at=_metadata_retrieved_at(cache_path),
                config=metadata_config,
            )
            if not metadata.execution_verified:
                excluded_windows.append({
                    "epoch": epoch, "reason": "metadata_not_execution_verified",
                    "exclude_reasons": list(metadata.exclude_reasons),
                })
                continue
            metadata_by_epoch[epoch] = metadata

        observations = _load_chainlink_observations(
            rtds_path, guard, date, until=end + timedelta(seconds=2),
        )
        settled: dict[int, tuple[MarketMetadata, SettlementResult]] = {}
        incomplete: list[dict[str, Any]] = []
        for epoch, metadata in sorted(metadata_by_epoch.items()):
            result = settle_market(
                metadata.to_settlement_market(), observations, settlement_config,
            )
            if result.status == "settled" and result.outcome is not None:
                settled[epoch] = (metadata, result)
            else:
                incomplete.append({
                    "epoch": epoch,
                    "status": result.status,
                    "reasons": list(result.reasons),
                })

        tokens: set[str] = set()
        for metadata, _ in settled.values():
            if metadata.up_token_id:
                tokens.add(metadata.up_token_id)
            if metadata.down_token_id:
                tokens.add(metadata.down_token_id)
        targets: list[datetime] = []
        for _, result in settled.values():
            for tau in cfg.snapshot_taus_seconds:
                target = result.close_timestamp - timedelta(seconds=tau)
                if start <= target <= end:
                    targets.append(target)
        stream = _stream_clob_range(
            clob_path, guard, date, start=start, end=end,
            tokens=tokens, targets=targets,
            max_messages=cfg.max_clob_messages,
        )

        window_predictions = {"A": 0, "B": 0}
        for epoch, (metadata, result) in sorted(settled.items()):
            window_id = f"{date}-{epoch}"
            all_windows[window_id] = result.outcome  # type: ignore[assignment]
            if metadata.tick_size is None or metadata.min_order_size is None:
                excluded_windows.append({
                    "epoch": epoch, "reason": "execution_parameters_missing",
                })
                continue
            engine_a = EngineA(engine_a_config,
                               fee_schedule=metadata.fee_schedule)
            engine_b = EngineB(engine_b_config,
                               fee_schedule=metadata.fee_schedule)
            for tau in cfg.snapshot_taus_seconds:
                target = result.close_timestamp - timedelta(seconds=tau)
                if target < start or target > end:
                    continue
                snapshot_books = stream.books_at.get(target, {})
                up_view = snapshot_books.get(metadata.up_token_id or "")
                down_view = snapshot_books.get(metadata.down_token_id or "")
                if up_view is None or down_view is None \
                        or up_view.best_bid is None or up_view.best_ask is None \
                        or down_view.best_bid is None or down_view.best_ask is None:
                    skipped_snapshots.append({
                        "date": date, "epoch": epoch, "tau_seconds": tau,
                        "reason": "book_unavailable_at_snapshot",
                    })
                    continue
                tracker = FeatureTracker(
                    config=feature_config,
                    market_id=metadata.condition_id,
                    window_start=result.window_start,
                    close_timestamp=result.close_timestamp,
                    strike=result.strike if result.strike is not None else 0.0,
                    equality_resolves_up=metadata.equality_resolves_up,
                    reference_role="settlement",
                )
                if result.strike is None:
                    skipped_snapshots.append({
                        "date": date, "epoch": epoch, "tau_seconds": tau,
                        "reason": "strike_unavailable",
                    })
                    continue
                for observation in observations:
                    if observation.timestamp > target \
                            or observation.received_timestamp > target:
                        continue
                    if observation.timestamp < result.window_start - timedelta(
                        seconds=120
                    ):
                        continue
                    tracker.add_spot(
                        observation.timestamp, observation.value,
                        source=observation.source,
                        received_timestamp=observation.received_timestamp,
                    )
                tracker.add_book(
                    up_view.bids, up_view.asks,
                    timestamp=up_view.last_update or target,
                    received_timestamp=up_view.last_update or target,
                )
                for trade_ts, asset, price, size, side in stream.trades:
                    if asset == metadata.up_token_id and trade_ts <= target:
                        tracker.add_trade(
                            trade_ts, price, size, side=side,
                            token_id=asset,
                        )
                snapshot = tracker.snapshot(target, token_id=metadata.up_token_id)
                quotes = MarketQuotes(
                    market_id=metadata.condition_id,
                    up=TokenQuote(
                        metadata.up_token_id, up_view.best_bid, up_view.best_ask,
                        up_view.bid_size, up_view.ask_size,
                    ),
                    down=TokenQuote(
                        metadata.down_token_id, down_view.best_bid,
                        down_view.best_ask, down_view.bid_size,
                        down_view.ask_size,
                    ),
                    tick_size=metadata.tick_size,
                    min_order_size=metadata.min_order_size,
                )
                decision_b = engine_b.decide(
                    snapshot, quotes, calibration=None,
                    strike_agreement=None, active_order=False,
                )
                decision_a = engine_a.decide(
                    snapshot, quotes, fill_probability=None,
                    calibration=None,
                )
                for name, decision in (("A", decision_a), ("B", decision_b)):
                    if decision.probability_up is None:
                        skipped_snapshots.append({
                            "date": date, "epoch": epoch,
                            "tau_seconds": tau, "engine": name,
                            "reason": "probability_unavailable",
                        })
                        continue
                    predictions[name].append(EvalPrediction(
                        prediction_id=decision.decision_id,
                        engine=name,
                        market_id=metadata.condition_id,
                        window_id=window_id,
                        day=date,
                        timestamp=target,
                        probability_up=decision.probability_up,
                        action=decision.action,
                        z=decision.b1_z_adjusted,
                        phase=snapshot.phase,
                        fair_value=decision.fair_value,
                        executable_price=decision.executable_price,
                        execution_adjusted_edge=decision.execution_adjusted_edge,
                    ))
                    window_predictions[name] += 1

        per_date[date] = {
            "date": date,
            "mode": scope.mode,
            "excluded_checks": list(scope.excluded_checks),
            "clob_active": scope.clob_active,
            "settlement_active": scope.settlement_active,
            "clob_messages": stream.messages,
            "metadata_epochs": sorted(metadata_by_epoch),
            "markets_loaded": len(metadata_by_epoch),
            "markets_settled": len(settled),
            "markets_incomplete": len(incomplete),
            "incomplete_windows": incomplete,
            "excluded_windows": excluded_windows,
            "reference_observations": len(observations),
            "snapshots_attempted": len(targets),
            "predictions": window_predictions,
            "settled_outcomes": {
                str(epoch): result.outcome for epoch, (_, result) in settled.items()
            },
            "settlement_strata": {
                str(epoch): result.stratum
                for epoch, (_, result) in settled.items()
            },
        }

    conditions = Conditions(
        fee_model="gamma_feeSchedule_per_market",
        fill_model=broker_config.queue_model.value,
        latency_ms=broker_config.latency_ms,
        queue_model=broker_config.queue_model.value,
        settlement_source="chainlink_btc_usd",
        model_input_source="chainlink_btc_usd",
    )
    evaluation_payload: dict[str, Any] | None = None
    evaluation_markdown = ""
    if all_windows and predictions["A"] and predictions["B"]:
        run_a = EngineRun(
            "A", conditions, all_windows, tuple(predictions["A"]), (),
            config_count=1, model_version=engine_a_config.model_version,
        )
        run_b = EngineRun(
            "B", conditions, all_windows, tuple(predictions["B"]), (),
            config_count=1, model_version=engine_b_config.model_version,
        )
        report = evaluate_engines(run_a, run_b, config=evaluation_config)
        evaluation_payload = report.to_dict()
        evaluation_markdown = report.render_markdown()

    holdout_sha256 = hashlib.sha256(holdout_path.read_bytes()).hexdigest()
    finished = datetime.now(timezone.utc)
    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at": format_utc(finished),
        "runtime_seconds": round(time_module.time() - monotonic_start, 3),
        "scope": {
            "dates": list(dates),
            "start_clock": cfg.start_clock,
            "end_clock": cfg.end_clock,
            "snapshot_taus_seconds": list(cfg.snapshot_taus_seconds),
            "paper_only": True,
            "holdout_sha256": holdout_sha256,
            "holdout_data_read": False,
            "rtds_excluded_dates": list(audit.excluded_from_rtds_dependent_checks),
            "clob_active_dates": list(audit.clob_active_dates),
            "metadata_cache": cfg.metadata_cache,
            "metadata_source": (
                "public Gamma API events cached locally; no authenticated access"
            ),
            "archives": {
                day.date: {
                    "clob_active": day.clob_archive_active,
                    "rtds_active": day.rtds_archive_active,
                    "excluded_checks": list(day.excluded_checks),
                }
                for day in audit.dates
            },
        },
        "per_date": per_date,
        "skipped_snapshots": skipped_snapshots,
        "broker_instances": {
            "A": "independent PaperBroker instance available; no gated order",
            "B": "independent PaperBroker instance available; no gated order",
            "config": {
                "latency_ms": broker_config.latency_ms,
                "queue_model": broker_config.queue_model.value,
                "queue_fraction": broker_config.queue_fraction,
                "cancellation_uncertainty_shares": (
                    broker_config.cancellation_uncertainty_shares
                ),
                "maker_rebate": 0.0,
            },
        },
        "evaluation": evaluation_payload,
        "limitations": [
            "Bounded two-market sample per date (01:00-01:10 UTC), not a full-day replay.",
            "No calibration sample of 100 observations per tail bucket exists in this bounded sample, so both engines correctly emit NO_TRADE and no paper fills are created.",
            "Queue position is unobservable; queue-dependent results remain uncertain.",
            "Latency is a scenario (500 ms conservative primary), not a measured venue latency.",
            "Public Binance/Coinbase spot archives are absent, so no proxy-shadow run is executed; the proxy path is covered by synthetic tests and never settles.",
            "2026-11-28 runs CLOB-only checks because BTC_rtds is unavailable; RTDS-dependent checks are excluded, not substituted.",
            "The sealed holdout 2026-11-01..27 was not read.",
        ],
    }
    output_path = repo / cfg.output_path
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    markdown_path = output_path.with_suffix(".md")
    lines = [
        "# Phase 3 bounded training replay",
        "",
        f"- Generated: {payload['generated_at']}",
        f"- Dates: {', '.join(dates)}",
        f"- Sample: {cfg.start_clock}–{cfg.end_clock} UTC, "
        "two 5-minute markets per date",
        "- Mode: paper-only; no orders, wallets, credentials, or authenticated endpoints.",
        f"- Holdout SHA-256 (config only, data unread): `{holdout_sha256}`",
        "",
        "## Per-date scope",
        "",
    ]
    for date in dates:
        item = per_date[date]
        lines.append(
            f"- **{date}** `{item['mode']}`: CLOB messages {item['clob_messages']}; "
            f"excluded checks {item['excluded_checks'] or 'none'}; "
            f"settled markets {item.get('markets_settled', 'n/a')}; "
            f"predictions A/B {item.get('predictions', 'n/a')}"
        )
    lines.extend(["", "## Evaluation", ""])
    lines.append(evaluation_markdown or "No settled windows with predictions.")
    lines.extend(["", "## Limitations", ""])
    lines.extend(f"- {item}" for item in payload["limitations"])
    lines.append("")
    markdown_path.write_text("\n".join(lines), encoding="utf-8")
    return payload
