from __future__ import annotations

from datetime import timedelta

import pytest

from crossedge_v2.broker import (
    BrokerConfig,
    PaperBroker,
    QueueModel,
    TakerRequest,
    walk_taker_book,
)
from crossedge_v2.metadata import FeeSchedule
from crossedge_v2.timeutil import parse_utc


T0 = parse_utc("2026-09-15T12:00:00Z")


def _fee(rate=0.05, *, taker_only=True):
    return FeeSchedule(
        fees_enabled=True, rate=rate, exponent=1.0, taker_only=taker_only,
        rebate_rate=0.0, verified=True, reasons=(), round_decimals=5,
    )


def _config(**overrides):
    values = dict(
        latency_ms=500.0,
        queue_model="conservative",
        queue_fraction=1.0,
        cancellation_uncertainty_shares=2.0,
        maker_fee_per_share=0.0,
        min_order_size=5.0,
        tick_size=0.01,
        max_order_lifetime_seconds=30.0,
        max_active_orders_per_market=2,
        max_exposure_usd=2.0,
    )
    values.update(overrides)
    return BrokerConfig(**values)


def _broker(engine="B", **overrides):
    return PaperBroker(
        engine=engine,
        config=_config(**overrides),
        fee_schedule=_fee(),
        model_version="test-1",
    )


def test_post_only_validation_and_tick_rounding_rejections():
    broker = _broker()
    intent = broker.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.61,
        quantity=5.0, created_at=T0, best_bid=0.60, best_ask=0.61,
        displayed_size_at_limit=10.0,
    )
    assert intent.status == "REJECTED"
    assert "post_only_would_cross" in intent.reasons

    bad_tick = broker.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.605,
        quantity=5.0, created_at=T0, best_bid=0.59, best_ask=0.61,
        displayed_size_at_limit=10.0,
    )
    assert bad_tick.status == "REJECTED"
    assert "price_not_on_tick" in bad_tick.reasons

    too_small = broker.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.59,
        quantity=1.0, created_at=T0, best_bid=0.58, best_ask=0.61,
        displayed_size_at_limit=10.0,
    )
    assert too_small.status == "REJECTED"
    assert "below_min_order_size" in too_small.reasons


def test_latency_blocks_fills_until_arrival():
    broker = _broker(latency_ms=500.0)
    order = broker.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.60,
        quantity=5.0, created_at=T0, best_bid=0.59, best_ask=0.61,
        displayed_size_at_limit=0.0,
    )
    assert order.status == "OPEN"
    assert order.arrival_at == T0 + timedelta(milliseconds=500)
    # A sell trade at the limit before arrival cannot fill the order.
    broker.observe_trade(T0 + timedelta(milliseconds=200), price=0.60, size=100.0,
                         aggressor="SELL")
    assert order.filled_quantity == 0.0
    # After arrival, eligible volume consumes queue and then fills.
    broker.observe_trade(T0 + timedelta(milliseconds=600), price=0.59, size=7.0,
                         aggressor="SELL", trade_through=True)
    assert order.filled_quantity == pytest.approx(5.0)
    assert order.status == "FILLED"


def test_conservative_queue_requires_volume_beyond_queue_and_touch_is_not_fill():
    broker = _broker(queue_model="conservative", queue_fraction=1.0,
                     cancellation_uncertainty_shares=2.0)
    order = broker.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.60,
        quantity=5.0, created_at=T0, best_bid=0.59, best_ask=0.61,
        displayed_size_at_limit=4.0,
    )
    assert order.queue_ahead == pytest.approx(6.0)
    assert order.queue_uncertain is True
    assert order.fill_model == "conservative"
    # Touch only: never a fill.
    broker.observe_trade(T0 + timedelta(seconds=1), price=0.60, size=100.0,
                         aggressor="SELL", trade_through=False)
    assert order.filled_quantity == 0.0
    # Eligible volume first consumes queue ahead, then partially fills.
    broker.observe_trade(T0 + timedelta(seconds=2), price=0.60, size=8.0,
                         aggressor="SELL", trade_through=True)
    assert order.filled_quantity == pytest.approx(2.0)
    assert order.status == "PARTIAL"
    broker.observe_trade(T0 + timedelta(seconds=3), price=0.59, size=10.0,
                         aggressor="SELL", trade_through=True)
    assert order.filled_quantity == pytest.approx(5.0)
    assert order.status == "FILLED"


def test_optimistic_is_diagnostic_and_base_uses_queue():
    optimistic = _broker(queue_model="optimistic",
                         cancellation_uncertainty_shares=0.0)
    order = optimistic.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.60,
        quantity=5.0, created_at=T0, best_bid=0.59, best_ask=0.61,
        displayed_size_at_limit=100.0,
    )
    optimistic.observe_trade(T0 + timedelta(seconds=1), price=0.60, size=1.0,
                             aggressor="SELL", trade_through=False)
    assert order.filled_quantity == pytest.approx(5.0)
    assert order.queue_uncertain is True
    assert order.fill_model == "optimistic"

    base = _broker(queue_model="base", queue_fraction=1.0,
                   cancellation_uncertainty_shares=0.0)
    base_order = base.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.60,
        quantity=5.0, created_at=T0, best_bid=0.59, best_ask=0.61,
        displayed_size_at_limit=4.0,
    )
    base.observe_trade(T0 + timedelta(seconds=1), price=0.60, size=3.0,
                       aggressor="SELL", trade_through=False)
    assert base_order.filled_quantity == 0.0
    base.observe_trade(T0 + timedelta(seconds=2), price=0.60, size=2.0,
                       aggressor="SELL", trade_through=False)
    assert base_order.filled_quantity == pytest.approx(1.0)


def test_cancel_reprice_expiry_and_order_record_fields():
    broker = _broker(max_order_lifetime_seconds=10.0)
    order = broker.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.60,
        quantity=5.0, created_at=T0, best_bid=0.59, best_ask=0.61,
        displayed_size_at_limit=10.0,
    )
    record = order.to_dict()
    for key in (
        "order_id", "market_id", "token_id", "side", "limit_price", "quantity",
        "created_at", "arrival_at", "queue_ahead", "fill_quantity",
        "remaining_quantity", "cancel_time", "cancel_reason",
        "repricing_history", "execution_assumptions", "engine", "model_version",
    ):
        assert key in record
    assert record["engine"] == "B"
    assert record["model_version"] == "test-1"
    assert "queue_position_unobservable" in record["execution_assumptions"]

    repriced = broker.reprice(order.order_id, new_limit_price=0.59,
                              at=T0 + timedelta(seconds=2), best_bid=0.58,
                              best_ask=0.60, displayed_size_at_limit=3.0)
    assert repriced.limit_price == 0.59
    assert len(repriced.repricing_history) == 1
    assert repriced.queue_ahead == pytest.approx(5.0)  # 3 displayed + 2 uncertainty

    cancelled = broker.cancel(order.order_id, at=T0 + timedelta(seconds=3),
                              reason="manual")
    assert cancelled.status == "CANCELLED"
    assert cancelled.cancel_reason == "manual"

    expiring = broker.submit_maker(
        market_id="m2", token_id="up", side="BUY", limit_price=0.60,
        quantity=5.0, created_at=T0, best_bid=0.59, best_ask=0.61,
        displayed_size_at_limit=10.0,
    )
    broker.expire_orders(T0 + timedelta(seconds=11))
    assert expiring.status == "EXPIRED"
    assert expiring.cancel_reason == "expired"


def test_taker_depth_walk_fee_and_minimums():
    fee = _fee(rate=0.05)
    asks = [(0.60, 10.0), (0.61, 20.0), (0.62, 30.0)]
    result = walk_taker_book(
        asks, shares=12.0, max_top_fraction=0.5, fee_schedule=fee,
        min_order_size=5.0,
    )
    # Top level is capped at 50% of 10 = 5 shares, then walks the next level.
    assert result.executable is True
    assert result.filled_shares == pytest.approx(12.0)
    assert result.average_price == pytest.approx((5.0 * 0.60 + 7.0 * 0.61) / 12.0)
    expected_fee = sum(
        fee.fee_for_shares(size, price)
        for size, price in ((5.0, 0.60), (7.0, 0.61))
    )
    assert result.fee_usd == pytest.approx(expected_fee)
    assert result.effective_price == pytest.approx(
        (result.notional_usd + expected_fee) / 12.0
    )

    limited = walk_taker_book(
        asks, shares=12.0, max_top_fraction=0.5, fee_schedule=fee,
        min_order_size=5.0, max_shares=8.0,
    )
    assert limited.filled_shares == pytest.approx(8.0)

    empty = walk_taker_book(
        [(0.60, 2.0)], shares=5.0, max_top_fraction=1.0, fee_schedule=fee,
        min_order_size=5.0,
    )
    assert empty.executable is False
    assert "insufficient_depth" in empty.reasons

    below_min = walk_taker_book(
        asks, shares=1.0, max_top_fraction=0.5, fee_schedule=fee,
        min_order_size=5.0,
    )
    assert below_min.executable is False
    assert "below_min_order_size" in below_min.reasons


def test_taker_request_never_exceeds_top_fraction_and_uses_fetched_fee():
    broker = _broker()
    request = TakerRequest(
        market_id="m1", token_id="up", side="BUY", shares=100.0,
        max_top_fraction=0.25,
    )
    result = broker.execute_taker(request, asks=[(0.60, 10.0), (0.61, 10.0)],
                                 bids=[(0.59, 10.0)])
    assert result.top_level_cap == pytest.approx(2.5)
    assert result.levels[0] == pytest.approx((0.60, 2.5))
    assert result.filled_shares <= 12.5
    assert result.fee_usd > 0.0
    assert result.fee_rate == pytest.approx(0.05)


def test_independent_instances_and_adverse_selection_markouts():
    a = _broker(engine="A")
    b = _broker(engine="B")
    oa = a.submit_maker(market_id="m1", token_id="up", side="BUY",
                       limit_price=0.60, quantity=5.0, created_at=T0,
                       best_bid=0.59, best_ask=0.61,
                       displayed_size_at_limit=0.0)
    assert b.active_orders == ()
    a.observe_trade(T0 + timedelta(seconds=1), price=0.60, size=7.0,
                    aggressor="SELL", trade_through=True)
    assert oa.status == "FILLED"
    assert b.fills == ()

    fill = a.fills[0]
    a.record_markout(fill.fill_id, "+1s", 0.58)
    a.record_markout(fill.fill_id, "+5s", 0.55)
    a.record_markout(fill.fill_id, "+30s", 0.54)
    a.record_markout(fill.fill_id, "settlement", 0.50)
    record = a.fills[0].to_dict()
    assert record["markouts"]["+1s"] == pytest.approx(-0.02)
    assert record["markouts"]["+5s"] == pytest.approx(-0.05)
    assert record["adverse_selection"] is True
    assert record["markout_status"] == "adverse"


def test_position_accounting_and_settlement_pnl():
    broker = _broker()
    order = broker.submit_maker(
        market_id="m1", token_id="up", side="BUY", limit_price=0.60,
        quantity=5.0, created_at=T0, best_bid=0.59, best_ask=0.61,
        displayed_size_at_limit=0.0,
    )
    broker.observe_trade(T0 + timedelta(seconds=1), price=0.60, size=7.0,
                         aggressor="SELL", trade_through=True)
    assert order.status == "FILLED"
    assert broker.position("up") == pytest.approx(5.0)
    assert broker.cash_usd == pytest.approx(-3.0)
    pnl = broker.settle(token_id="up", outcome="up", at=T0 + timedelta(minutes=5))
    assert pnl.payout_usd == pytest.approx(5.0)
    assert pnl.realized_pnl_usd == pytest.approx(2.0)
    assert broker.position("up") == 0.0
    assert broker.cash_usd == pytest.approx(2.0)


def test_queue_model_enum_and_config_validation():
    assert QueueModel("conservative") is QueueModel.CONSERVATIVE
    with pytest.raises(ValueError):
        _config(queue_model="magic")
    with pytest.raises(ValueError):
        _config(latency_ms=-1.0)
    with pytest.raises(ValueError):
        _config(queue_fraction=0.0)
    with pytest.raises(ValueError):
        _config(tick_size=0.0)
