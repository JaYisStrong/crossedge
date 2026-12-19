from __future__ import annotations

from datetime import timedelta

import pytest

from crossedge_v2.evaluator import (
    Conditions,
    EngineRun,
    EvalFill,
    EvalPrediction,
    EvaluationConfig,
    EvaluatorError,
    evaluate_engines,
)
from crossedge_v2.timeutil import parse_utc


START = parse_utc("2026-09-15T00:00:00Z")


def _conditions(**overrides):
    values = dict(
        fee_model="gamma_feeSchedule:rate=0.05,exponent=1",
        fill_model="conservative",
        latency_ms=500.0,
        queue_model="conservative",
        settlement_source="chainlink_btc_usd",
        model_input_source="chainlink_btc_usd",
    )
    values.update(overrides)
    return Conditions(**values)


def _run(engine="A", *, days=2, windows_per_day=2, fill_count=None,
         pnl=-0.1, conditions=None, probability=0.6, outcomes=None,
         markouts=None, config_count=1):
    conditions = conditions or _conditions()
    windows = {}
    predictions = []
    fills = []
    if outcomes is None:
        outcomes = {}
    index = 0
    for day in range(days):
        day_text = f"2026-09-{15 + day:02d}"
        for w in range(windows_per_day):
            window_id = f"{day_text}-w{w}"
            outcome = outcomes.get(window_id, "up" if index % 2 == 0 else "down")
            windows[window_id] = outcome
            ts = START + timedelta(days=day, minutes=5 * w)
            predictions.append(EvalPrediction(
                prediction_id=f"{engine}-p{index}",
                engine=engine,
                market_id=f"m{index}",
                window_id=window_id,
                day=day_text,
                timestamp=ts,
                probability_up=probability,
                action="BUY" if fill_count is None or index < fill_count else "NO_TRADE",
                z=1.0 if index % 2 == 0 else -1.0,
                phase="settlement_sensitive",
                fair_value=0.7,
                executable_price=0.6,
                execution_adjusted_edge=0.05,
            ))
            index += 1
    n_fills = len(windows) if fill_count is None else fill_count
    for i in range(n_fills):
        window_id = sorted(windows)[i % len(windows)]
        day_text = window_id[:10]
        token = "up" if i % 2 == 0 else "down"
        value = pnl if not callable(pnl) else pnl(i, day_text)
        fills.append(EvalFill(
            fill_id=f"{engine}-f{i}",
            engine=engine,
            market_id=f"m{i}",
            window_id=window_id,
            day=day_text,
            timestamp=START + timedelta(seconds=i),
            token_id=token,
            side="BUY",
            price=0.6,
            shares=5.0,
            fee_usd=0.01,
            pnl_usd=value,
            markouts=markouts or {},
        ))
    return EngineRun(
        engine=engine,
        conditions=conditions,
        windows=windows,
        predictions=tuple(predictions),
        fills=tuple(fills),
        config_count=config_count,
        model_version="test",
    )


def _config(**overrides):
    values = dict(bootstrap_iterations=300, bootstrap_seed=11, confidence=0.95,
                  min_fills=400, min_days=10, ece_bins=10)
    values.update(overrides)
    return EvaluationConfig(**values)


def test_identical_conditions_windows_and_settlement_source_are_enforced():
    a = _run("A")
    b = _run("B", conditions=_conditions(latency_ms=1000.0))
    with pytest.raises(EvaluatorError):
        evaluate_engines(a, b, config=_config())

    b2 = _run("B", windows_per_day=3)
    with pytest.raises(EvaluatorError):
        evaluate_engines(a, b2, config=_config())

    b3 = _run("B")
    object.__setattr__(b3, "windows", {**dict(b3.windows), "2026-09-15-w0": "down"})
    with pytest.raises(EvaluatorError):
        evaluate_engines(a, b3, config=_config())

    proxy = _run("B", conditions=_conditions(
        settlement_source="binance_coinbase_twap60_proxy"
    ))
    with pytest.raises(EvaluatorError):
        evaluate_engines(a, proxy, config=_config())

    same_engine = _run("A")
    with pytest.raises(EvaluatorError):
        evaluate_engines(a, same_engine, config=_config())


def test_known_metrics_brier_logloss_calibration_pnl_drawdown_and_payoff():
    windows = {f"w{i}": ("up" if i in (0, 2) else "down") for i in range(4)}
    conditions = _conditions()
    predictions = []
    fills = []
    probs = [0.8, 0.2, 0.7, 0.4]
    pnls = [1.0, -0.5, 2.0, -1.0]
    for i, (prob, pnl) in enumerate(zip(probs, pnls)):
        day = "2026-09-15" if i < 2 else "2026-09-16"
        predictions.append(EvalPrediction(
            prediction_id=f"p{i}", engine="A", market_id=f"m{i}",
            window_id=f"w{i}", day=day, timestamp=START + timedelta(seconds=i),
            probability_up=prob, action="BUY", z=0.5,
            phase="settlement_sensitive", fair_value=prob,
            executable_price=0.5, execution_adjusted_edge=0.1,
        ))
        fills.append(EvalFill(
            fill_id=f"f{i}", engine="A", market_id=f"m{i}", window_id=f"w{i}",
            day=day, timestamp=START + timedelta(seconds=i), token_id="up",
            side="BUY", price=0.5, shares=5.0, fee_usd=0.01, pnl_usd=pnl,
            markouts={"+1s": -0.02 if i == 0 else 0.01, "+5s": -0.03 if i == 0 else 0.0},
        ))
    a = EngineRun("A", conditions, windows, tuple(predictions), tuple(fills),
                  config_count=3)
    b = _run("B", days=2, windows_per_day=2, fill_count=4, pnl=0.0,
             config_count=4)
    # Align B's windows with the explicit four-window set.
    object.__setattr__(b, "windows", windows)
    b_preds = []
    b_fills = []
    for i in range(4):
        day = "2026-09-15" if i < 2 else "2026-09-16"
        b_preds.append(EvalPrediction(
            prediction_id=f"bp{i}", engine="B", market_id=f"m{i}",
            window_id=f"w{i}", day=day, timestamp=START + timedelta(seconds=i),
            probability_up=0.5, action="BUY", z=0.0,
            phase="settlement_sensitive", fair_value=0.5,
            executable_price=0.5, execution_adjusted_edge=0.0,
        ))
        b_fills.append(EvalFill(
            fill_id=f"bf{i}", engine="B", market_id=f"m{i}", window_id=f"w{i}",
            day=day, timestamp=START + timedelta(seconds=i), token_id="up",
            side="BUY", price=0.5, shares=5.0, fee_usd=0.01, pnl_usd=0.0,
        ))
    object.__setattr__(b, "predictions", tuple(b_preds))
    object.__setattr__(b, "fills", tuple(b_fills))

    report = evaluate_engines(a, b, config=_config())
    metrics = report.to_dict()["engines"]["A"]
    assert metrics["net_pnl_usd"] == pytest.approx(1.5)
    assert metrics["gross_pnl_usd"] == pytest.approx(1.54)
    assert metrics["net_pnl_per_fill"] == pytest.approx(0.375)
    assert metrics["net_pnl_per_share"] == pytest.approx(0.075)
    assert metrics["net_pnl_per_market"] == pytest.approx(0.375)
    assert metrics["win_rate"] == pytest.approx(0.5)
    assert metrics["average_win_usd"] == pytest.approx(1.5)
    assert metrics["average_loss_usd"] == pytest.approx(-0.75)
    assert metrics["payoff_asymmetry"] == pytest.approx(2.0)
    assert metrics["max_drawdown_usd"] == pytest.approx(1.0)
    expected_brier = ((0.8 - 1) ** 2 + (0.2 - 0) ** 2 + (0.7 - 1) ** 2 + (0.4 - 0) ** 2) / 4
    assert metrics["brier_score"] == pytest.approx(expected_brier)
    assert metrics["log_loss"] > 0.0
    assert 0.0 <= metrics["expected_calibration_error"] <= 1.0
    assert metrics["effective_sample_size"] > 0.0
    assert metrics["fill_count"] == 4
    assert metrics["adverse_selection_fill_share"] == pytest.approx(0.25)
    assert metrics["markout_mean"]["+5s"] == pytest.approx(-0.0075)
    assert metrics["one_sided_fill_count"] == 4
    assert metrics["paired_fill_count"] == 0
    assert metrics["verdict"] == "INSUFFICIENT_EVIDENCE"
    assert metrics["bootstrap_ci_95"] is not None
    assert metrics["bootstrap_ci_95"][0] <= metrics["bootstrap_ci_95"][1]

    payload = report.to_dict()
    assert payload["primary_fill_model"] == "conservative"
    assert payload["multiple_comparisons"]["total_configurations"] == 7
    assert payload["multiple_comparisons"]["within_budget"] is True
    assert "ADVERSE SELECTION" in report.render_markdown()
    assert payload["head_to_head"]["paired_predictions"] == 4
    assert payload["head_to_head"]["conclusion"] in ("A", "B", "neither")


def _bulk_run(engine, pnl, *, days=10, per_day=40, markouts=None, conditions=None,
              config_count=1):
    windows = {}
    predictions = []
    fills = []
    for d in range(days):
        day = f"2026-09-{15 + d:02d}"
        for i in range(per_day):
            wid = f"{day}-w{i}"
            windows[wid] = "up" if (d + i) % 2 == 0 else "down"
            predictions.append(EvalPrediction(
                prediction_id=f"{engine}-{wid}", engine=engine,
                market_id=f"m-{wid}", window_id=wid, day=day,
                timestamp=START + timedelta(days=d, seconds=i),
                probability_up=0.6, action="BUY", z=0.5,
                phase="settlement_sensitive", fair_value=0.6,
                executable_price=0.5, execution_adjusted_edge=0.1,
            ))
            value = pnl(d, i) if callable(pnl) else pnl
            fills.append(EvalFill(
                fill_id=f"{engine}-f-{wid}", engine=engine,
                market_id=f"m-{wid}", window_id=wid, day=day,
                timestamp=START + timedelta(days=d, seconds=i),
                token_id="up", side="BUY", price=0.5, shares=5.0,
                fee_usd=0.01, pnl_usd=value, markouts=markouts or {},
            ))
    return EngineRun(engine, conditions or _conditions(), windows,
                     tuple(predictions), tuple(fills), config_count=config_count)


def test_verdicts_insufficient_negative_positive_and_fragile():
    insuff = evaluate_engines(_run("A"), _run("B"), config=_config())
    assert insuff.to_dict()["engines"]["A"]["verdict"] == "INSUFFICIENT_EVIDENCE"

    neg = evaluate_engines(
        _bulk_run("A", -0.1), _bulk_run("B", -0.1), config=_config()
    )
    assert neg.to_dict()["engines"]["A"]["verdict"] == "NEGATIVE_EDGE"

    pos = evaluate_engines(
        _bulk_run("A", 0.1), _bulk_run("B", 0.1), config=_config()
    )
    assert pos.to_dict()["engines"]["A"]["verdict"] == "POSITIVE_EDGE_SUPPORTED"

    slow_conditions = _conditions(latency_ms=1000.0)
    fragile = evaluate_engines(
        _bulk_run("A", 0.1), _bulk_run("B", 0.1), config=_config(),
        sensitivity_runs=(_bulk_run("A", -0.1, conditions=slow_conditions),),
    )
    payload = fragile.to_dict()
    assert payload["engines"]["A"]["verdict"] == "FRAGILE"
    assert payload["engines"]["B"]["verdict"] == "POSITIVE_EDGE_SUPPORTED"
    assert any(
        "fragile" in reason
        for reason in payload["engines"]["A"]["verdict_reasons"]
    )


def test_head_to_head_requires_statistical_support_and_reports_neither():
    a = _bulk_run("A", 0.1)
    b = _bulk_run("B", 0.1)
    report = evaluate_engines(a, b, config=_config())
    assert report.to_dict()["head_to_head"]["conclusion"] == "neither"

    better_b = _bulk_run("B", 0.1)
    # B predicts the realized outcome perfectly; A is confidently wrong.
    windows = better_b.windows
    bp = []
    for p in better_b.predictions:
        outcome = windows[p.window_id]
        bp.append(EvalPrediction(
            prediction_id=p.prediction_id, engine="B", market_id=p.market_id,
            window_id=p.window_id, day=p.day, timestamp=p.timestamp,
            probability_up=0.99 if outcome == "up" else 0.01,
            action="BUY", z=0.5, phase=p.phase, fair_value=p.fair_value,
            executable_price=p.executable_price,
            execution_adjusted_edge=p.execution_adjusted_edge,
        ))
    object.__setattr__(better_b, "predictions", tuple(bp))
    ap = []
    for p in a.predictions:
        outcome = windows[p.window_id]
        ap.append(EvalPrediction(
            prediction_id=p.prediction_id, engine="A", market_id=p.market_id,
            window_id=p.window_id, day=p.day, timestamp=p.timestamp,
            probability_up=0.01 if outcome == "up" else 0.99,
            action="BUY", z=0.5, phase=p.phase, fair_value=p.fair_value,
            executable_price=p.executable_price,
            execution_adjusted_edge=p.execution_adjusted_edge,
        ))
    object.__setattr__(a, "predictions", tuple(ap))
    report2 = evaluate_engines(a, better_b, config=_config())
    head = report2.to_dict()["head_to_head"]
    assert head["conclusion"] == "B"
    assert head["brier_difference_ci"][1] < 0.0


def test_head_to_head_never_names_a_winner_with_one_day_block():
    a = _bulk_run("A", 0.1, days=1)
    b = _bulk_run("B", 0.1, days=1)

    def rewrite(run, good):
        predictions = []
        for p in run.predictions:
            outcome = run.windows[p.window_id]
            correct = 1.0 if outcome == "up" else 0.0
            probability = correct if good else 1.0 - correct
            predictions.append(EvalPrediction(
                prediction_id=p.prediction_id, engine=p.engine,
                market_id=p.market_id, window_id=p.window_id, day=p.day,
                timestamp=p.timestamp, probability_up=probability,
                action=p.action, z=p.z, phase=p.phase, fair_value=p.fair_value,
                executable_price=p.executable_price,
                execution_adjusted_edge=p.execution_adjusted_edge,
            ))
        object.__setattr__(run, "predictions", tuple(predictions))

    rewrite(a, False)
    rewrite(b, True)
    head = evaluate_engines(a, b, config=_config()).to_dict()["head_to_head"]
    assert head["day_blocks"] == 1
    assert head["conclusion"] == "neither"
    assert "fewer than two" in head["note"]
