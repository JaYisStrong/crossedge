from __future__ import annotations

import math

import numpy as np
import pytest

from crossedge_v2.b1 import B1Result, b1_details, b1_probability, normal_cdf

SIGMA = 0.0008
K = 100.0


def test_formula_regions_and_continuity_at_sixty_seconds():
    inside = b1_details(100.0, 100.0, 30.0, 0.001, observed_integral=30.0 * 100.0)
    assert isinstance(inside, B1Result)
    assert inside.probability_up == pytest.approx(0.5, abs=1e-15)
    assert inside.mean == pytest.approx(100.0)
    expected_var = (0.001 * 100.0) ** 2 * (30.0 ** 3) / 10800.0
    assert inside.variance == pytest.approx(expected_var)
    assert inside.z == 0.0
    assert inside.formula_region == "in_window"

    before = b1_details(101.0, 100.0, 120.0, 0.001, observed_integral=0.0)
    assert before.mean == 101.0
    assert before.variance == pytest.approx((0.001 * 101.0) ** 2 * (120.0 - 40.0))
    assert before.formula_region == "pre_window"
    assert before.probability_up == pytest.approx(normal_cdf((101.0 - 100.0) / math.sqrt(before.variance)))

    at_sixty = b1_details(100.0, 100.0, 60.0, 0.001)
    just_before = b1_details(
        100.0, 100.0, 59.999999, 0.001,
        observed_integral=(60.0 - 59.999999) * 100.0,
    )
    assert at_sixty.mean == pytest.approx(just_before.mean, abs=1e-12)
    assert at_sixty.variance == pytest.approx(just_before.variance, abs=1e-7)


def test_uses_arithmetic_z_not_legacy_log_shortcut_and_equality_determinism():
    spot = 110.0
    tau = 300.0
    result = b1_details(spot, 100.0, tau, 0.01)
    sd = math.sqrt(result.variance)
    arithmetic_p = normal_cdf((spot - 100.0) / sd)
    legacy_log_p = normal_cdf(math.log(spot / 100.0) / (0.01 * math.sqrt(tau - 40.0)))
    assert result.probability_up == pytest.approx(arithmetic_p)
    assert abs(result.probability_up - legacy_log_p) > 1e-3

    equal_zero_vol_up = b1_details(100.0, 100.0, 10.0, 0.0, observed_integral=0.0)
    assert equal_zero_vol_up.mean == pytest.approx(1000.0 / 60.0)
    # Deterministic equality only when the settlement mean equals the strike.
    at_strike = b1_details(100.0, 100.0, 60.0, 0.0, equality_resolves_up=True)
    at_strike_down = b1_details(100.0, 100.0, 60.0, 0.0, equality_resolves_up=False)
    assert at_strike.probability_up == 1.0
    assert at_strike_down.probability_up == 0.0
    assert at_strike.variance == 0.0
    assert at_strike.z is None
    assert b1_probability(100.0, 100.0, 300.0, SIGMA) == pytest.approx(0.5)


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(spot=0.0, strike=100.0, tau_seconds=30.0, per_second_volatility=0.01),
        dict(spot=100.0, strike=0.0, tau_seconds=30.0, per_second_volatility=0.01),
        dict(spot=100.0, strike=100.0, tau_seconds=-1.0, per_second_volatility=0.01),
        dict(spot=100.0, strike=100.0, tau_seconds=30.0, per_second_volatility=-0.01),
        dict(spot=float("nan"), strike=100.0, tau_seconds=30.0, per_second_volatility=0.01),
        dict(spot=100.0, strike=float("inf"), tau_seconds=30.0, per_second_volatility=0.01),
        dict(spot=100.0, strike=100.0, tau_seconds=30.0, per_second_volatility=0.01,
             observed_integral=-1.0),
        dict(spot=100.0, strike=100.0, tau_seconds=61.0, per_second_volatility=0.01,
             observed_integral=10.0),
    ],
)
def test_invalid_inputs_raise(kwargs):
    with pytest.raises(ValueError):
        b1_details(**kwargs)


# --- synchronized Monte Carlo verification ---
TAUS = [300, 240, 180, 120, 60, 30, 10, 1]
Z_LEVELS = [-2.0, -0.5, -0.01, 0.0, 0.01, 0.5, 2.0]
N_MC = 40_000


def _standard_integrals(tau, n, seed):
    """Return independent standard Brownian integral ingredients."""
    rng = np.random.default_rng(seed)
    steps = int(round(tau))
    if tau > 60:
        pre_z = rng.normal(size=n)
        eps = rng.normal(size=(n, 60))
        path = np.concatenate([np.zeros((n, 1)), np.cumsum(eps, axis=1)], axis=1)
        integral = 0.5 * (path[:, :-1] + path[:, 1:]).sum(axis=1)
        integral += math.sqrt(60.0 / 12.0) * rng.normal(size=n)
        return pre_z, integral
    eps = rng.normal(size=(n, steps))
    path = np.concatenate([np.zeros((n, 1)), np.cumsum(eps, axis=1)], axis=1)
    integral = 0.5 * (path[:, :-1] + path[:, 1:]).sum(axis=1)
    integral += math.sqrt(steps / 12.0) * rng.normal(size=n)
    return None, integral


def _case_parameters(tau, z, sigma):
    var_factor = tau - 40.0 if tau > 60 else tau ** 3 / 10800.0
    root_v = math.sqrt(var_factor)
    if tau > 60:
        spot = K / (1.0 - z * sigma * root_v)
        integral = 0.0
    else:
        f = tau / 60.0
        observed_seconds = 60.0 - tau
        a_obs = K * (1.0002 if observed_seconds > 0 else 1.0)
        integral = observed_seconds * a_obs
        a_part = integral / 60.0
        spot = (K - a_part) / (f - z * sigma * root_v)
    return spot, integral


def test_monte_carlo_matches_closed_form_across_tau_grid_and_near_zero_logm_over_k():
    checked = 0
    for tau_index, tau in enumerate(TAUS):
        pre_z, std_integral = _standard_integrals(tau, N_MC, seed=9100 + tau_index)
        for z in Z_LEVELS:
            spot, integral = _case_parameters(tau, z, SIGMA)
            closed = b1_details(
                spot, K, tau, SIGMA, observed_integral=integral,
                equality_resolves_up=True,
            )
            c = SIGMA * spot
            if tau > 60:
                settlements = spot + c * math.sqrt(tau - 60.0) * pre_z + c * std_integral / 60.0
            else:
                settlements = (integral + tau * spot + c * std_integral) / 60.0
            mc = float(np.mean(settlements >= K))
            se = math.sqrt(max(mc * (1.0 - mc), 1e-12) / N_MC)
            assert abs(closed.probability_up - mc) <= 3.0 * se, (
                tau, z, closed.probability_up, mc, se, spot, integral
            )
            assert abs(math.log(closed.mean / K)) < 0.03
            checked += 1
    assert checked == len(TAUS) * len(Z_LEVELS)
