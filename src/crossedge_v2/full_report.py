"""Orchestration of the full-day training report.

Paper-only.  Reads collected approved-date records, performs a chronological
train/validation/test split, selects the Engine A ladder step and Engine B tail
variant on validation probability quality, calibrates out of sample, simulates
maker/taker paper orders, and writes the dual-track sizing tables.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from .broker import BrokerConfig, QueueModel, load_broker_config
from .decisions import CalibrationGate
from .engine_a import ChronologicalLogistic, EngineA, EngineAConfig, load_engine_a_config
from .engine_b import EngineB, EngineBConfig, load_engine_b_config
from .evaluator import (
    Conditions,
    EngineRun,
    EvalFill,
    EvalPrediction,
    EvaluationConfig,
    evaluate_engines,
    load_evaluation_config,
)
from .full_analysis import (
    FULL_TRAINING_DATES,
    FillCalibration,
    PlattParams,
    apply_platt,
    calibrate_fill_probability,
    chronological_split,
    fit_platt,
    maker_fill_calibration_rows,
    probability_metrics,
    raw_maker_fill_probability,
    record_quotes,
    simulate_maker_order,
    simulate_taker_order,
    tail_bucket_summary,
)
from .full_training import (
    DayRecords,
    FullReplayConfig,
    MarketWindow,
    SnapshotRecord,
    load_day_records,
)
from .metadata import load_metadata_config, parse_market_metadata
from .sizing import (
    OrderIntent,
    RiskConfig,
    build_sizing_report,
    load_risk_config,
    render_sizing_markdown,
    write_sizing_report,
)
from .timeutil import format_utc

__all__ = ["FullAnalysisConfig", "run_full_analysis", "load_full_days"]

_CLIP = 1e-3


def _logit(p: float) -> float:
    value = min(max(p, _CLIP), 1.0 - _CLIP)
    return math.log(value / (1.0 - value))


@dataclass(frozen=True)
class FullAnalysisConfig:
    dates: tuple[str, ...] = FULL_TRAINING_DATES
    probability_bins: int = 5
    min_bucket_observations: int = 100
    maker_margin: float = 0.01
    calibration_confidence: float = 0.95
    bootstrap_iterations: int = 1000
    bootstrap_seed: int = 7

    def __post_init__(self) -> None:
        dates = tuple(self.dates)
        if not dates:
            raise ValueError("dates must be nonempty")
        object.__setattr__(self, "dates", dates)
        if isinstance(self.probability_bins, bool) \
                or not isinstance(self.probability_bins, int) \
                or self.probability_bins < 2:
            raise ValueError("probability_bins must be an integer >= 2")
        if isinstance(self.min_bucket_observations, bool) \
                or not isinstance(self.min_bucket_observations, int) \
                or self.min_bucket_observations < 1:
            raise ValueError("min_bucket_observations must be a positive integer")
        if self.calibration_confidence not in (0.90, 0.95):
            raise ValueError("calibration_confidence must be 0.90 or 0.95")
        if self.bootstrap_iterations < 1:
            raise ValueError("bootstrap_iterations must be positive")


def load_full_days(
    repo_root: str | Path, replay_config: FullReplayConfig,
) -> dict[str, DayRecords]:
    repo = Path(repo_root).resolve()
    days: dict[str, DayRecords] = {}
    for date in replay_config.dates:
        days[date] = load_day_records(repo, replay_config, date)
    return days


def _features_for(record: SnapshotRecord, names: Sequence[str]) -> dict[str, float]:
    feature = record.feature
    mapping = {
        "return_5s": feature.returns.get(5),
        "return_15s": feature.returns.get(15),
        "return_30s": feature.returns.get(30),
        "return_60s": feature.returns.get(60),
        "return_acceleration": feature.return_acceleration,
        "ewma_volatility": feature.ewma_volatility_per_second,
        "trade_imbalance": feature.trade_imbalance,
        "obi": feature.obi,
        "distance_from_strike": feature.distance_from_strike,
        "time_remaining": feature.seconds_remaining,
        "market_probability": feature.midpoint,
        "zscore": feature.zscore,
        "ema_deviation": feature.ema_deviation,
        "reversal_frequency": feature.reversal_frequency,
        "rolling_std": feature.rolling_std,
        "volatility_adjusted_distance": feature.volatility_adjusted_distance,
    }
    return {
        name: 0.0 if mapping.get(name) is None else float(mapping[name])
        for name in names
    }


def _base_probability(record: SnapshotRecord) -> float | None:
    return record.feature.b1_probability_up


def _market_probability(record: SnapshotRecord) -> float | None:
    return record.feature.midpoint


def _train_models(
    records: Sequence[SnapshotRecord],
) -> dict[str, ChronologicalLogistic]:
    momentum = ChronologicalLogistic(
        EngineA.momentum_feature_names(), learning_rate=0.001, l2=0.01
    )
    mean_reversion = ChronologicalLogistic(
        EngineA.mean_reversion_feature_names(), learning_rate=0.001, l2=0.01
    )
    meta = ChronologicalLogistic(
        EngineA.meta_feature_names(), learning_rate=0.001, l2=0.01
    )
    for record in sorted(records, key=lambda item: item.target):
        label = 1 if record.market.outcome == "up" else 0
        base = _base_probability(record)
        market = _market_probability(record)
        momentum_features = _features_for(record, EngineA.momentum_feature_names())
        reversion_features = _features_for(
            record, EngineA.mean_reversion_feature_names())
        momentum_p = momentum.predict(momentum_features)
        reversion_p = mean_reversion.predict(reversion_features)
        if base is not None and market is not None:
            meta.update(record.target, {
                "logit_base": _logit(base),
                "logit_momentum": _logit(momentum_p),
                "logit_mean_reversion": _logit(reversion_p),
                "obi": _features_for(record, ("obi",))["obi"],
                "logit_market": _logit(market),
            }, label)
        momentum.update(record.target, momentum_features, label)
        mean_reversion.update(record.target, reversion_features, label)
    return {
        "momentum": momentum,
        "mean_reversion": mean_reversion,
        "meta": meta,
    }


def _step_probability(
    record: SnapshotRecord, step: str, models: Mapping[str, ChronologicalLogistic],
) -> float | None:
    base = _base_probability(record)
    market = _market_probability(record)
    if step == "A0":
        return market
    if step == "A1":
        return base
    if step == "A2":
        return models["momentum"].predict(
            _features_for(record, EngineA.momentum_feature_names()))
    if step == "A3":
        return models["mean_reversion"].predict(
            _features_for(record, EngineA.mean_reversion_feature_names()))
    if step == "A4":
        if base is None or market is None:
            return None
        momentum_p = models["momentum"].predict(
            _features_for(record, EngineA.momentum_feature_names()))
        reversion_p = models["mean_reversion"].predict(
            _features_for(record, EngineA.mean_reversion_feature_names()))
        return models["meta"].predict({
            "logit_base": _logit(base),
            "logit_momentum": _logit(momentum_p),
            "logit_mean_reversion": _logit(reversion_p),
            "obi": _features_for(record, ("obi",))["obi"],
            "logit_market": _logit(market),
        })
    raise ValueError(f"unknown ladder step: {step}")


def _pairs(
    records: Sequence[SnapshotRecord], step: str,
    models: Mapping[str, ChronologicalLogistic],
) -> list[tuple[float, int]]:
    out: list[tuple[float, int]] = []
    for record in records:
        probability = _step_probability(record, step, models)
        if probability is None:
            continue
        out.append((probability, 1 if record.market.outcome == "up" else 0))
    return out


def _platt_on(rows: Sequence[tuple[float, int]]) -> PlattParams | None:
    if not rows:
        return None
    return fit_platt([(_logit(p), y) for p, y in rows])


def _apply_calibration(
    rows: Sequence[tuple[float, int]], params: PlattParams | None,
) -> list[tuple[float, int]]:
    if params is None:
        return list(rows)
    return [(apply_platt(params, _logit(p)), y) for p, y in rows]


def _metrics(rows: Sequence[tuple[float, int]], bins: int,
             *, calibrated: bool) -> dict[str, Any]:
    if not rows:
        return {"count": 0, "brier_score": None, "log_loss": None,
                "expected_calibration_error": None, "calibrated": calibrated}
    payload = probability_metrics(
        [p for p, _ in rows], [y for _, y in rows], bins=bins)
    payload["calibrated"] = calibrated
    return payload


def _select_step(
    train_records: Sequence[SnapshotRecord],
    validation_records: Sequence[SnapshotRecord],
    models: Mapping[str, ChronologicalLogistic],
    bins: int,
) -> dict[str, Any]:
    table: dict[str, Any] = {}
    train_rows = {step: _pairs(train_records, step, models)
                  for step in ("A0", "A1", "A2", "A3", "A4")}
    for step in ("A0", "A1", "A2", "A3", "A4"):
        rows = _pairs(validation_records, step, models)
        params = _platt_on(train_rows[step])
        raw = _metrics(rows, bins, calibrated=False)
        calibrated = _metrics(_apply_calibration(rows, params), bins,
                              calibrated=True)
        table[step] = {
            "raw": raw,
            "calibrated": calibrated,
            "platt": params.to_dict() if params is not None else None,
        }
    if table["A0"]["raw"]["log_loss"] is None:
        raise ValueError("A0 produced no validation probabilities")
    selected = "A0"
    adoption: list[dict[str, Any]] = []
    for step in ("A1", "A2", "A3", "A4"):
        candidate = table[step]["raw"]
        incumbent = table[selected]["raw"]
        improves = (
            candidate["log_loss"] is not None
            and candidate["log_loss"] < incumbent["log_loss"]
            and candidate["brier_score"] is not None
            and candidate["brier_score"] <= incumbent["brier_score"]
        )
        adoption.append({
            "step": step,
            "from": selected,
            "improves_log_loss_and_brier": improves,
            "log_loss": candidate["log_loss"],
            "incumbent_log_loss": incumbent["log_loss"],
        })
        if improves:
            selected = step
    return {"selected": selected, "table": table, "adoption": adoption}


def _b_probability(record: SnapshotRecord, tail_mode: str,
                   multiplier: float, df: float) -> float | None:
    p = record.feature.b1_probability_up
    z = record.feature.b1_z
    if p is None:
        return None
    if tail_mode == "gaussian" or z is None:
        return p
    if tail_mode == "volatility_multiplier":
        from .b1 import normal_cdf
        return normal_cdf(z / multiplier)
    if tail_mode == "student_t":
        from .engine_b import student_t_cdf
        return student_t_cdf(z, df)
    raise ValueError(f"unknown tail mode: {tail_mode}")


def _b_pairs(records: Sequence[SnapshotRecord], variant: Mapping[str, Any]) -> list[tuple[float, int]]:
    out: list[tuple[float, int]] = []
    for record in records:
        p = _b_probability(
            record, variant["tail_mode"], variant["multiplier"], variant["df"])
        if p is None:
            continue
        out.append((p, 1 if record.market.outcome == "up" else 0))
    return out


def _select_b(
    train_records: Sequence[SnapshotRecord],
    validation_records: Sequence[SnapshotRecord],
    bins: int,
) -> dict[str, Any]:
    variants = {
        "gaussian": {"tail_mode": "gaussian", "multiplier": 1.0, "df": 6.0},
        "volatility_multiplier_1.25": {
            "tail_mode": "volatility_multiplier", "multiplier": 1.25, "df": 6.0},
        "volatility_multiplier_1.5": {
            "tail_mode": "volatility_multiplier", "multiplier": 1.5, "df": 6.0},
        "student_t_6": {"tail_mode": "student_t", "multiplier": 1.0, "df": 6.0},
        "student_t_10": {"tail_mode": "student_t", "multiplier": 1.0, "df": 10.0},
    }
    table: dict[str, Any] = {}
    for name, variant in variants.items():
        train_rows = _b_pairs(train_records, variant)
        rows = _b_pairs(validation_records, variant)
        params = _platt_on(train_rows)
        table[name] = {
            "variant": variant,
            "raw": _metrics(rows, bins, calibrated=False),
            "calibrated": _metrics(_apply_calibration(rows, params), bins,
                                   calibrated=True),
            "platt": params.to_dict() if params is not None else None,
        }
    candidates = [
        name for name, payload in table.items()
        if payload["raw"]["log_loss"] is not None
    ]
    if not candidates:
        raise ValueError("no Engine B variant produced validation probabilities")
    selected = min(
        candidates,
        key=lambda name: (
            table[name]["raw"]["log_loss"], table[name]["raw"]["brier_score"], name
        ),
    )
    return {"selected": selected, "table": table, "variants": variants}


def _bucket_gate(
    probability: float, prior: Sequence[tuple[float, int]], *,
    bins: int, confidence: float,
) -> CalibrationGate:
    index = min(int(probability * bins), bins - 1)
    observations = 0
    wins = 0
    for p, y in prior:
        if min(int(p * bins), bins - 1) == index:
            observations += 1
            wins += y
    return CalibrationGate(observations, wins, confidence)


def _queue_ahead(book: Any, broker_config: BrokerConfig) -> float:
    queue = book.bid_size * broker_config.queue_fraction
    if broker_config.queue_model is QueueModel.CONSERVATIVE:
        queue += broker_config.cancellation_uncertainty_shares
    return queue


def _record_raw_fill_probability(
    record: SnapshotRecord, token_id: str, broker_config: BrokerConfig,
) -> float:
    book = record.up_book if token_id == record.market.up_token_id else record.down_book
    return raw_maker_fill_probability(
        recent_trade_volume=(
            record.feature.aggressive_buy_volume
            + record.feature.aggressive_sell_volume
        ),
        queue_ahead=_queue_ahead(book, broker_config),
        min_order_size=record.market.min_order_size,
        horizon_seconds=broker_config.max_order_lifetime_seconds,
        observation_seconds=60.0,
    )


def _fill_calibrations(
    days: Mapping[str, DayRecords], split: Any, broker_config: BrokerConfig,
) -> dict[str, Any]:
    rows_by_day = {
        date: maker_fill_calibration_rows(day.records, broker_config)
        for date, day in days.items()
    }
    train_rows = [row for date in split.train for row in rows_by_day[date]]
    validation_rows = [row for date in split.validation for row in rows_by_day[date]]
    test_rows = [row for date in split.test for row in rows_by_day[date]]
    if not train_rows:
        raise ValueError("no maker calibration rows on the training days")
    train_fit = calibrate_fill_probability(train_rows)
    train_validation_fit = calibrate_fill_probability(train_rows + validation_rows)

    def report(rows: Sequence[tuple[float, int]], calibration: FillCalibration) -> dict[str, Any]:
        if not rows:
            return {"count": 0, "raw_brier": None, "calibrated_brier": None}
        raw_brier = sum((p - y) ** 2 for p, y in rows) / len(rows)
        calibrated_brier = sum(
            (calibration.predict(p) - y) ** 2 for p, y in rows
        ) / len(rows)
        return {
            "count": len(rows),
            "raw_brier": raw_brier,
            "calibrated_brier": calibrated_brier,
            "raw_fill_rate": sum(y for _, y in rows) / len(rows),
            "calibrated_fill_rate": (
                sum(calibration.predict(p) for p, _ in rows) / len(rows)
            ),
        }

    validation_report = report(validation_rows, train_fit)
    trusted = bool(
        validation_report.get("raw_brier") is not None
        and validation_report.get("calibrated_brier") is not None
        and validation_report["calibrated_brier"]
        < validation_report["raw_brier"] - 1e-6
    )
    return {
        "train_fit": train_fit,
        "train_validation_fit": train_validation_fit,
        "validation": validation_report,
        "test": report(test_rows, train_validation_fit),
        "trusted": trusted,
        "rows_by_day": {date: len(rows) for date, rows in rows_by_day.items()},
    }


def _decide_a(
    record: SnapshotRecord, step: str, models: Mapping[str, ChronologicalLogistic],
    gate: CalibrationGate, fill_probability: float, config: EngineAConfig,
    *, role: str,
) -> Any:
    engine = EngineA(
        replace(config, ladder_step=step, execution_mode=role),
        fee_schedule=record.market.fee_schedule,
    )
    return engine.decide(
        record.feature, record_quotes(record),
        fill_probability=fill_probability if role == "maker" else 1.0,
        calibration=gate,
        momentum_model=models["momentum"],
        mean_reversion_model=models["mean_reversion"],
        meta_model=models["meta"],
    )


def _decide_b(
    record: SnapshotRecord, variant: Mapping[str, Any], gate: CalibrationGate,
    config: EngineBConfig, *, role: str,
) -> Any:
    engine = EngineB(
        replace(
            config,
            tail_mode=variant["tail_mode"],
            tail_volatility_multiplier=variant["multiplier"],
            student_t_df=variant["df"],
            execution_mode=role,
        ),
        fee_schedule=record.market.fee_schedule,
    )
    return engine.decide(
        record.feature, record_quotes(record),
        calibration=gate, strike_agreement=True, active_order=False,
    )


def _simulate_decision(
    record: SnapshotRecord, decision: Any, role: str,
    broker_config: BrokerConfig,
) -> dict[str, Any] | None:
    if decision.action != "BUY" or decision.token_id is None:
        return None
    if role == "maker":
        book = record.up_book if decision.token_id == record.market.up_token_id \
            else record.down_book
        limit = decision.executable_price
        if limit is None or limit >= book.best_ask:
            limit = max(
                book.best_bid - 0.01, record.market.tick_size
            )
        result = simulate_maker_order(
            record, decision.token_id, limit, record.market.min_order_size,
            broker_config, engine=decision.engine,
        )
    else:
        result = simulate_taker_order(
            record, decision.token_id, record.market.min_order_size,
            broker_config, engine=decision.engine,
        )
    result.update({
        "engine": decision.engine,
        "role": role,
        "window_id": record.market.window_id,
        "date": record.date,
        "target": record.target,
        "token_id": decision.token_id,
        "probability_up": decision.probability_up,
        "edge": decision.execution_adjusted_edge,
    })
    return result


def _aggregate(simulations: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for engine in ("A", "B", "diagnostic"):
        for role in ("maker", "taker"):
            subset = [
                item for item in simulations
                if item["engine"] == engine and item["role"] == role
            ]
            if not subset:
                out[f"{engine}_{role}"] = {
                    "orders": 0, "filled": 0, "fill_rate": None,
                    "shares": 0.0, "net_pnl_usd": 0.0,
                    "markout_mean": {}, "adverse_selection_share": None,
                }
                continue
            filled = [item for item in subset if item["filled"]]
            horizons = sorted({
                horizon for item in filled for horizon in item["markouts"]
            })
            markout_mean = {}
            for horizon in horizons:
                values = [
                    item["markouts"][horizon] for item in filled
                    if horizon in item["markouts"]
                ]
                markout_mean[horizon] = sum(values) / len(values)
            out[f"{engine}_{role}"] = {
                "orders": len(subset),
                "filled": len(filled),
                "fill_rate": len(filled) / len(subset),
                "shares": sum(item["shares"] for item in filled),
                "net_pnl_usd": sum(item["pnl_usd"] for item in filled),
                "markout_mean": markout_mean,
                "adverse_selection_share": (
                    sum(
                        1 for item in filled
                        if any(value < 0 for value in item["markouts"].values())
                    ) / len(filled) if filled else None
                ),
            }
    return out


def _calibration_dict(calibration: FillCalibration) -> dict[str, Any]:
    return {
        "params": calibration.params.to_dict() if calibration.params else None,
        "raw_brier": calibration.raw_brier,
        "calibrated_brier": calibration.calibrated_brier,
        "count": calibration.count,
    }


def _build_eval_run(
    engine: str, role: str, records: Sequence[SnapshotRecord],
    decisions: Mapping[str, Any], simulations: Sequence[Mapping[str, Any]],
    conditions: Conditions, config_count: int, model_version: str,
) -> EngineRun:
    windows = {record.market.window_id: record.market.outcome for record in records}
    predictions = []
    for record in records:
        decision = decisions.get(record.key)
        if decision is None or decision.probability_up is None:
            continue
        predictions.append(EvalPrediction(
            prediction_id=decision.decision_id,
            engine=engine,
            market_id=record.market.condition_id,
            window_id=record.market.window_id,
            day=record.date,
            timestamp=record.target,
            probability_up=decision.probability_up,
            action=decision.action,
            z=decision.b1_z_adjusted,
            phase=record.feature.phase,
            fair_value=decision.fair_value,
            executable_price=decision.executable_price,
            execution_adjusted_edge=decision.execution_adjusted_edge,
        ))
    fills = []
    for index, item in enumerate(simulations):
        if not item.get("filled"):
            continue
        offset = item.get("fill_offset_seconds") or 0.0
        fills.append(EvalFill(
            fill_id=f"{engine}-{role}-{index}",
            engine=engine,
            market_id=item["record"].market.condition_id,
            window_id=item["record"].market.window_id,
            day=item["record"].date,
            timestamp=item["record"].target + timedelta(seconds=offset),
            token_id=item["token_id"],
            side="BUY",
            price=item.get("average_price") or item.get("limit_price") or 0.0,
            shares=item["shares"],
            fee_usd=item["fee_usd"],
            pnl_usd=item["pnl_usd"],
            markouts=item.get("markouts", {}),
        ))
    return EngineRun(
        engine, conditions, windows, tuple(predictions), tuple(fills),
        config_count=config_count, model_version=model_version,
    )


def _metadata_map_for_day(
    repo: Path, date: str, cache: Path,
) -> dict[str, MarketMetadata]:
    config = load_metadata_config(repo / "config/v2/metadata.json")
    base = int(datetime.fromisoformat(date + "T00:00:00+00:00").timestamp())
    out: dict[str, MarketMetadata] = {}
    for index in range(288):
        epoch = base + index * 300
        path = cache / f"{epoch}.json"
        if not path.is_file():
            continue
        try:
            event = json.loads(path.read_text(encoding="utf-8"))
            metadata = parse_market_metadata(
                event,
                retrieved_at=datetime.fromtimestamp(
                    path.stat().st_mtime, tz=timezone.utc),
                config=config,
            )
        except (OSError, ValueError, KeyError, TypeError):
            # A single malformed cached event must not abort the report; the
            # affected market simply has no execution metadata.
            continue
        out[metadata.condition_id] = metadata
    return out


def _sizing_report(
    repo: Path, test_records: Sequence[SnapshotRecord],
    decisions: Mapping[tuple[str, str, str], Any], cache: Path,
) -> tuple[dict[str, Any], str]:
    if not test_records:
        raise ValueError("no test records for sizing")
    metadata: dict[str, MarketMetadata] = {}
    for date in sorted({record.date for record in test_records}):
        metadata.update(_metadata_map_for_day(repo, date, cache))
    risk_config = load_risk_config(repo / "config/v2/risk.json")
    intents = []
    seen: set[tuple[str, str]] = set()
    for record in test_records:
        for engine, role in (("A", "maker"), ("B", "taker")):
            decision = decisions.get((record.key, engine, role))
            if decision is None:
                continue
            if decision.execution_adjusted_edge is not None \
                    and decision.token_id is not None:
                token = decision.token_id
                book = record.up_book if token == record.market.up_token_id \
                    else record.down_book
                if book.best_ask is None:
                    continue
                limit = decision.executable_price
                if limit is None or limit <= 0.0 or limit >= book.best_ask:
                    limit = book.best_ask
                intents.append(OrderIntent(
                    intent_id=f"gated-{engine}-{role}-{record.key}",
                    engine=f"{engine}-{role}",
                    market_id=record.market.condition_id,
                    token_id=token,
                    side="BUY",
                    limit_price=limit,
                    quantity=record.market.min_order_size,
                    execution_adjusted_edge=decision.execution_adjusted_edge,
                    liquidity_role=role,
                ))
                seen.add((engine, record.key))
            # Research candidate table independent of whether every gate
            # passed: 1-share unit edge and executable-size capacity are both
            # reported, never silently resized.
            if (engine, record.key) in seen:
                continue
            probability = decision.probability_up
            ask = record.up_book.best_ask
            if probability is None or ask is None:
                continue
            fee = record.market.fee_schedule.fee_per_share(ask, role="taker")
            edge = probability - ask - fee
            intents.append(OrderIntent(
                intent_id=f"candidate-{engine}-{record.key}",
                engine=f"{engine}-candidate",
                market_id=record.market.condition_id,
                token_id=record.market.up_token_id,
                side="BUY",
                limit_price=ask,
                quantity=record.market.min_order_size,
                execution_adjusted_edge=edge,
                liquidity_role="taker",
            ))
    if not intents:
        return {
            "summary": {
                "unit_edge_rows": 0, "executable_risk_rows": 0,
                "executable_eligible": 0, "non_executable": 0,
                "non_executable_reason_counts": {},
            },
            "header": {},
        }, "No candidate intents were generated."
    report = build_sizing_report(
        intents, metadata, risk_config,
        generated_at=max(record.target for record in test_records),
    )
    return report, render_sizing_markdown(report)


def _decisions_and_fills(
    records: Sequence[SnapshotRecord],
    *,
    a_step: str,
    b_variant: Mapping[str, Any],
    models: Mapping[str, ChronologicalLogistic],
    a_prior: Sequence[tuple[float, int]],
    b_prior: Sequence[tuple[float, int]],
    fill_calibration: FillCalibration,
    engine_a_config: EngineAConfig,
    engine_b_config: EngineBConfig,
    broker_config: BrokerConfig,
    analysis_config: FullAnalysisConfig,
    fill_probability_trusted: bool = True,
) -> tuple[dict[tuple[str, str, str], Any], list[dict[str, Any]]]:
    decisions: dict[tuple[str, str, str], Any] = {}
    simulations: list[dict[str, Any]] = []
    for record in records:
        p_a = _step_probability(record, a_step, models)
        p_b = _b_probability(
            record, b_variant["tail_mode"], b_variant["multiplier"],
            b_variant["df"],
        )
        raw_up = _record_raw_fill_probability(
            record, record.market.up_token_id, broker_config)
        raw_down = _record_raw_fill_probability(
            record, record.market.down_token_id, broker_config)
        fill_probability = (
            fill_calibration.predict(min(raw_up, raw_down))
            if fill_probability_trusted else 0.0
        )
        if p_a is not None:
            gate_a = _bucket_gate(
                p_a, a_prior, bins=analysis_config.probability_bins,
                confidence=analysis_config.calibration_confidence,
            )
            for role in ("maker", "taker"):
                decision = _decide_a(
                    record, a_step, models, gate_a, fill_probability,
                    engine_a_config, role=role,
                )
                decisions[(record.key, "A", role)] = decision
                simulation = _simulate_decision(
                    record, decision, role, broker_config)
                if simulation is not None:
                    simulation["record"] = record
                    simulations.append(simulation)
        if p_b is not None:
            gate_b = _bucket_gate(
                p_b, b_prior, bins=analysis_config.probability_bins,
                confidence=analysis_config.calibration_confidence,
            )
            for role in ("taker", "maker"):
                decision = _decide_b(
                    record, b_variant, gate_b, engine_b_config, role=role,
                )
                decisions[(record.key, "B", role)] = decision
                simulation = _simulate_decision(
                    record, decision, role, broker_config)
                if simulation is not None:
                    simulation["record"] = record
                    simulations.append(simulation)
    return decisions, simulations


def _diagnostic_simulations(
    records: Sequence[SnapshotRecord], broker_config: BrokerConfig,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for record in records:
        for role, token in (
            ("maker", record.market.up_token_id),
            ("taker", record.market.up_token_id),
        ):
            try:
                if role == "maker":
                    book = record.up_book
                    limit = max(
                        book.best_bid - 0.01, record.market.tick_size)
                    result = simulate_maker_order(
                        record, token, limit, record.market.min_order_size,
                        broker_config, engine="diagnostic",
                    )
                else:
                    result = simulate_taker_order(
                        record, token, record.market.min_order_size,
                        broker_config, engine="diagnostic",
                    )
            except ValueError:
                continue
            result.update({
                "engine": "diagnostic", "role": role,
                "window_id": record.market.window_id, "date": record.date,
                "target": record.target, "token_id": token,
                "probability_up": None, "edge": None,
            })
            out.append(result)
    return out


def run_full_analysis(
    repo_root: str | Path,
    *,
    replay_config: FullReplayConfig | None = None,
    analysis_config: FullAnalysisConfig | None = None,
) -> dict[str, Any]:
    repo = Path(repo_root).resolve()
    replay = replay_config if replay_config is not None else FullReplayConfig(
        dates=FULL_TRAINING_DATES)
    cfg = analysis_config if analysis_config is not None else FullAnalysisConfig()
    if not isinstance(replay, FullReplayConfig):
        raise ValueError("replay_config must be FullReplayConfig")
    if not isinstance(cfg, FullAnalysisConfig):
        raise ValueError("analysis_config must be FullAnalysisConfig")
    if tuple(sorted(replay.dates)) != tuple(sorted(cfg.dates)):
        raise ValueError("replay and analysis date sets must match")

    days = load_full_days(repo, replay)
    split = chronological_split(cfg.dates)
    records_by_day = {date: day.records for date, day in days.items()}
    train_records = [r for date in split.train for r in records_by_day[date]]
    validation_records = [
        r for date in split.validation for r in records_by_day[date]
    ]
    test_records = [r for date in split.test for r in records_by_day[date]]
    if not train_records or not validation_records or not test_records:
        raise ValueError("every split must contain snapshot records")

    broker_config = load_broker_config(repo / "config/v2/broker.json")
    engine_a_config = load_engine_a_config(repo / "config/v2/engine_a.json")
    engine_b_config = load_engine_b_config(repo / "config/v2/engine_b.json")
    evaluation_config = load_evaluation_config(repo / "config/v2/evaluator.json")

    models = _train_models(train_records)
    engine_a_selection = _select_step(
        train_records, validation_records, models, cfg.probability_bins)
    engine_b_selection = _select_b(
        train_records, validation_records, cfg.probability_bins)
    a_step = engine_a_selection["selected"]
    b_selected = engine_b_selection["selected"]
    b_variant = engine_b_selection["variants"][b_selected]
    fill_calibration = _fill_calibrations(days, split, broker_config)

    a_train_rows = _pairs(train_records, a_step, models)
    a_validation_rows = _pairs(validation_records, a_step, models)
    b_train_rows = _b_pairs(train_records, b_variant)
    b_validation_rows = _b_pairs(validation_records, b_variant)

    validation_decisions, validation_sims = _decisions_and_fills(
        validation_records,
        a_step=a_step, b_variant=b_variant, models=models,
        a_prior=a_train_rows, b_prior=b_train_rows,
        fill_calibration=fill_calibration["train_fit"],
        engine_a_config=engine_a_config, engine_b_config=engine_b_config,
        broker_config=broker_config, analysis_config=cfg,
        fill_probability_trusted=fill_calibration["trusted"],
    )
    test_decisions, test_sims = _decisions_and_fills(
        test_records,
        a_step=a_step, b_variant=b_variant, models=models,
        a_prior=a_train_rows + a_validation_rows,
        b_prior=b_train_rows + b_validation_rows,
        fill_calibration=fill_calibration["train_validation_fit"],
        engine_a_config=engine_a_config, engine_b_config=engine_b_config,
        broker_config=broker_config, analysis_config=cfg,
        fill_probability_trusted=fill_calibration["trusted"],
    )
    diagnostic_sims = _diagnostic_simulations(test_records, broker_config)

    a_test_rows = _pairs(test_records, a_step, models)
    b_test_rows = _b_pairs(test_records, b_variant)
    a_test_params = _platt_on(a_validation_rows)
    b_test_params = _platt_on(b_validation_rows)
    a_test_calibrated = _metrics(
        _apply_calibration(a_test_rows, a_test_params),
        cfg.probability_bins, calibrated=True,
    )
    b_test_calibrated = _metrics(
        _apply_calibration(b_test_rows, b_test_params),
        cfg.probability_bins, calibrated=True,
    )

    conditions = Conditions(
        fee_model="gamma_feeSchedule_per_market",
        fill_model="conservative",
        latency_ms=broker_config.latency_ms,
        queue_model=broker_config.queue_model.value,
        settlement_source="chainlink_btc_usd",
        model_input_source="chainlink_btc_usd",
    )

    def role_decisions(engine: str, role: str) -> dict[str, Any]:
        return {
            key: decision
            for (key, engine_name, role_name), decision in test_decisions.items()
            if engine_name == engine and role_name == role
        }

    def role_sims(engine: str, role: str) -> list[dict[str, Any]]:
        return [
            item for item in test_sims
            if item["engine"] == engine and item["role"] == role
        ]

    evaluator_payloads: dict[str, Any] = {}
    for role, a_role, b_role in (
        ("maker", "maker", "maker"), ("taker", "taker", "taker"),
    ):
        run_a = _build_eval_run(
            "A", a_role, test_records, role_decisions("A", a_role),
            role_sims("A", a_role), conditions, 5, engine_a_config.model_version,
        )
        run_b = _build_eval_run(
            "B", b_role, test_records, role_decisions("B", b_role),
            role_sims("B", b_role), conditions, 5, engine_b_config.model_version,
        )
        if run_a.predictions and run_b.predictions:
            report = evaluate_engines(run_a, run_b, config=evaluation_config)
            evaluator_payloads[role] = report.to_dict()
        else:
            evaluator_payloads[role] = None

    sizing, sizing_markdown = _sizing_report(
        repo, test_records, test_decisions, repo / replay.metadata_cache,
    )
    sizing_dir = repo / Path(replay.output_path).parent / "phase3_full_sizing"
    sizing_paths = write_sizing_report(sizing, sizing_dir) if sizing.get("header") else {}

    fills_test = _aggregate(test_sims)
    fills_validation = _aggregate(validation_sims)
    fills_diagnostic = _aggregate(diagnostic_sims)

    payload: dict[str, Any] = {
        "schema_version": 1,
        "scope": {
            "dates": list(cfg.dates),
            "split": split.to_dict(),
            "records_per_day": {
                date: len(records_by_day[date]) for date in cfg.dates
            },
            "settlement_per_day": {
                date: days[date].settlement for date in cfg.dates
            },
            "clob_messages_per_day": {
                date: days[date].clob_messages for date in cfg.dates
            },
            "paper_only": True,
            "holdout_data_read": False,
        },
        "engine_a": {
            "selected": a_step,
            "adoption": engine_a_selection.get("adoption", []),
            "validation_table": engine_a_selection["table"],
            "test_raw": _metrics(a_test_rows, cfg.probability_bins,
                                 calibrated=False),
            "test_calibrated": a_test_calibrated,
            "test_platt": a_test_params.to_dict() if a_test_params else None,
            "test_tail_buckets": tail_bucket_summary(
                [p for p, _ in _apply_calibration(a_test_rows, a_test_params)],
                [y for _, y in _apply_calibration(a_test_rows, a_test_params)],
                bin_count=cfg.probability_bins,
            ),
            "models": {
                name: {
                    "coefficients": list(model.coefficients),
                    "updates": model.updates,
                    "feature_names": list(model.feature_names),
                }
                for name, model in models.items()
            },
        },
        "engine_b": {
            "selected": b_selected,
            "variant": b_variant,
            "validation_table": engine_b_selection["table"],
            "test_raw": _metrics(b_test_rows, cfg.probability_bins,
                                 calibrated=False),
            "test_calibrated": b_test_calibrated,
            "test_platt": b_test_params.to_dict() if b_test_params else None,
            "test_tail_buckets": tail_bucket_summary(
                [p for p, _ in _apply_calibration(b_test_rows, b_test_params)],
                [y for _, y in _apply_calibration(b_test_rows, b_test_params)],
                bin_count=cfg.probability_bins,
            ),
        },
        "fill_probability_calibration": {
            "train_fit": _calibration_dict(fill_calibration["train_fit"]),
            "train_validation_fit": _calibration_dict(
                fill_calibration["train_validation_fit"]),
            "trusted": fill_calibration["trusted"],
            "validation": fill_calibration["validation"],
            "test": fill_calibration["test"],
            "rows_by_day": fill_calibration["rows_by_day"],
        },
        "fills": {
            "validation": fills_validation,
            "test": fills_test,
            "diagnostic_test_all_snapshots": fills_diagnostic,
        },
        "evaluator": evaluator_payloads,
        "sizing": {
            "summary": sizing["summary"],
            "header": sizing.get("header", {}),
            "paths": {name: str(path) for name, path in sizing_paths.items()},
        },
        "assumptions": [
            "queue position is unobservable; queue-dependent results are uncertain",
            "500 ms latency is the conservative primary scenario, not a measured value",
            "maker rebates are zero in the base case",
            "the public spot-TWAP proxy is a model input only and never settles",
            "legacy provisional settlement windows are stratified separately",
            "fill probability is a causal proxy Platt-calibrated on earlier days",
            "the holdout 2026-11-01..27 was not read",
        ],
        "limitations": [
            "One final-test day (2026-09-19) cannot satisfy the pre-registered 10-day/400-fill verdict gates; verdicts are INSUFFICIENT_EVIDENCE.",
            "Only two-sided top-of-book snapshots are recorded; one-sided extreme markets are skipped.",
            "Settlement incompleteness under the 2-second Chainlink gap rule excludes affected windows.",
            "Markouts beyond a maker order's 30-second lifetime use the captured one-second mid series; settlement markouts use the Chainlink outcome.",
            "The $50 executable report is a risk-capacity report, not proof of live realizability.",
        ],
    }
    payload["markdown"] = _render_full_markdown(payload, sizing_markdown)

    output = repo / replay.output_path
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n",
                      encoding="utf-8")
    (repo / replay.report_path).write_text(payload["markdown"], encoding="utf-8")
    return payload


def _fmt(value: Any, digits: int = 6) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, float)):
        return f"{float(value):.{digits}f}"
    return str(value)


def _render_full_markdown(payload: Mapping[str, Any],
                          sizing_markdown: str) -> str:
    scope = payload["scope"]
    lines = [
        "# CrossEdge v2 full-day training replay",
        "",
        "- Mode: paper-only research; no orders, wallets, credentials, or authenticated endpoints.",
        "- Settlement: archived Chainlink RTDS only. Public spot-TWAP proxy is never a settlement source.",
        "- Holdout `2026-11-01..27`: not read.",
        "",
        "## Scope and split",
        "",
        f"- Dates: {', '.join(scope['dates'])}",
        f"- Train: {', '.join(scope['split']['train'])}",
        f"- Validation: {', '.join(scope['split']['validation'])}",
        f"- Test: {', '.join(scope['split']['test'])}",
        "",
        "| Date | Snapshot records | Settled windows | Incomplete | Messages |",
        "|---|---:|---:|---:|---:|",
    ]
    for date in scope["dates"]:
        settlement = scope["settlement_per_day"][date]
        incomplete = max(
            int(settlement.get("metadata_windows", 0))
            - int(settlement.get("settled_windows", 0))
            - int(settlement.get("excluded_windows", 0)),
            0,
        )
        lines.append(
            f"| {date} | {scope['records_per_day'][date]} | "
            f"{settlement.get('settled_windows', 0)} | "
            f"{incomplete} | "
            f"{scope['clob_messages_per_day'][date]} |"
        )
    lines.extend([
        "",
        "## Engine A ladder (selected on validation probability quality)",
        "",
        "| Step | Validation Brier | Validation log loss | Calibrated log loss |",
        "|---|---:|---:|---:|",
    ])
    for step, item in payload["engine_a"]["validation_table"].items():
        lines.append(
            f"| {step} | {_fmt(item['raw']['brier_score'])} | "
            f"{_fmt(item['raw']['log_loss'])} | "
            f"{_fmt(item['calibrated']['log_loss'])} |"
        )
    a = payload["engine_a"]
    lines.extend([
        "",
        f"Selected: **{a['selected']}**. Final-test raw Brier/log loss: "
        f"{_fmt(a['test_raw']['brier_score'])} / {_fmt(a['test_raw']['log_loss'])}; "
        f"Platt-calibrated: {_fmt(a['test_calibrated']['brier_score'])} / "
        f"{_fmt(a['test_calibrated']['log_loss'])}.",
        "",
        "### Engine A test tail buckets",
        "",
        "| Bucket range | N | Mean p | Empirical | Wilson lower |",
        "|---|---:|---:|---:|---:|",
    ])
    for item in a["test_tail_buckets"]:
        lines.append(
            f"| {item['bucket_range'][0]:.2f}-{item['bucket_range'][1]:.2f} | "
            f"{item['count']} | {item['mean_probability']:.4f} | "
            f"{item['empirical_win_rate']:.4f} | {item['wilson_lower']:.4f} |"
        )
    lines.extend([
        "",
        "## Engine B tail variants",
        "",
        "| Variant | Validation Brier | Validation log loss | Calibrated log loss |",
        "|---|---:|---:|---:|",
    ])
    for name, item in payload["engine_b"]["validation_table"].items():
        lines.append(
            f"| {name} | {_fmt(item['raw']['brier_score'])} | "
            f"{_fmt(item['raw']['log_loss'])} | "
            f"{_fmt(item['calibrated']['log_loss'])} |"
        )
    b = payload["engine_b"]
    lines.extend([
        "",
        f"Selected: **{b['selected']}**. Final-test raw Brier/log loss: "
        f"{_fmt(b['test_raw']['brier_score'])} / {_fmt(b['test_raw']['log_loss'])}; "
        f"Platt-calibrated: {_fmt(b['test_calibrated']['brier_score'])} / "
        f"{_fmt(b['test_calibrated']['log_loss'])}.",
        "",
        "### Engine B test tail buckets",
        "",
        "| Bucket range | N | Mean p | Empirical | Wilson lower |",
        "|---|---:|---:|---:|---:|",
    ])
    for item in b["test_tail_buckets"]:
        lines.append(
            f"| {item['bucket_range'][0]:.2f}-{item['bucket_range'][1]:.2f} | "
            f"{item['count']} | {item['mean_probability']:.4f} | "
            f"{item['empirical_win_rate']:.4f} | {item['wilson_lower']:.4f} |"
        )
    fill_cal = payload["fill_probability_calibration"]
    lines.extend([
        "",
        "## Fill-probability calibration",
        "",
        f"Calibration trusted for maker gates: **{fill_cal['trusted']}**",
        "",
        "| Set | N | Raw Brier | Calibrated Brier | Observed fill rate |",
        "|---|---:|---:|---:|---:|",
    ])
    for name in ("validation", "test"):
        item = fill_cal[name]
        lines.append(
            f"| {name} | {item.get('count', 0)} | "
            f"{item.get('raw_brier')} | {item.get('calibrated_brier')} | "
            f"{item.get('raw_fill_rate')} |"
        )
    lines.extend([
        "",
        "## Paper fills and markouts",
        "",
        "| Engine / role / set | Orders | Filled | Fill rate | Net PnL | Markouts | Adverse share |",
        "|---|---:|---:|---:|---:|---|---:|",
    ])
    for set_name, key in (
        ("validation", "validation"), ("test", "test"),
        ("diagnostic test", "diagnostic_test_all_snapshots"),
    ):
        for engine_role, item in payload["fills"][key].items():
            lines.append(
                f"| {engine_role} / {set_name} | {item['orders']} | "
                f"{item['filled']} | {item['fill_rate']} | "
                f"{item['net_pnl_usd']:.4f} | {item['markout_mean']} | "
                f"{item['adverse_selection_share']} |"
            )
    lines.extend([
        "",
        "## Identical-condition evaluator",
        "",
        "| Role | Engine | Verdict | Fills | Net PnL/fill | Bootstrap CI | Brier |",
        "|---|---|---|---:|---:|---|---:|",
    ])
    for role in ("maker", "taker"):
        report = payload["evaluator"].get(role)
        if not report:
            lines.append(f"| {role} | - | not available | 0 | - | - | - |")
            continue
        for engine in ("A", "B"):
            item = report["engines"][engine]
            lines.append(
                f"| {role} | {engine} | {item['verdict']} | "
                f"{item['fill_count']} | {item['net_pnl_per_fill']} | "
                f"{item['bootstrap_ci']} | {item['brier_score']} |"
            )
    lines.extend(["", "## 1-share unit-edge table and $50 executable risk report", ""])
    lines.append(sizing_markdown)
    lines.extend(["", "## Assumptions and limitations", ""])
    for item in payload["assumptions"]:
        lines.append(f"- {item}")
    for item in payload["limitations"]:
        lines.append(f"- {item}")
    lines.append("")
    return "\n".join(lines)
