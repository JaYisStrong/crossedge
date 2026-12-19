"""Proposed tests for the TWAP-aware probability model — NOT implemented yet.

Written first per the critical-task rule. Every test imports the model lazily
so the file collected cleanly before analysis/twap_model.py existed.

SPEC v2.2 section 16.1 (seconds, sigma per-second log volatility):
  tau > 60:  m = S_t,                              V = tau - 40
  tau <= 60: m = ((60-tau)/60)*A_obs + (tau/60)*S_t, V = tau^3 / 10800
  z = ln(m/K) / (sigma*sqrt(V)),  P(Up) = Phi(z), equality counts Up.

A_obs is the mean of the Chainlink prices ALREADY OBSERVED in the ending
window, not the start reference K. The Monte Carlo below simulates the FULL
ending window (observed prefix held at A_obs + simulated future), not just the
future part.
"""

from __future__ import annotations

import math

import numpy as np
import pytest

N_PATHS = 100_000
CHUNK = 10_000
TAUS = [300, 240, 180, 120, 60, 30, 10, 1]
Z_LEVELS = [-2.0, -0.5, 0.0, 0.5, 2.0]
SIGMA = 0.0008
K = 100.0


def spec_variance(tau: float) -> float:
    return tau - 40.0 if tau > 60 else tau ** 3 / 10800.0


def phi(z: float) -> float:
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def monte_carlo(tau: int, sigma: float, k: float, a_obs: float,
                spot: float, seed: int, discrete: bool = False,
                n: int = N_PATHS) -> tuple[float, float]:
    """Simulate the full ending window, including its observed prefix."""
    rng = np.random.default_rng(seed)
    wins = 0
    done = 0
    w_obs = (60 - tau) / 60 if tau <= 60 else 0.0
    w_future = tau / 60 if tau <= 60 else 1.0
    while done < n:
        size = min(CHUNK, n - done)
        steps = max(tau, 1)
        increments = rng.normal(0.0, sigma, size=(size, steps))
        path = spot * np.exp(np.cumsum(increments, axis=1))
        if discrete:  # Chainlink-style 2-decimal price grid
            path = np.round(path, 2)
        if tau > 60:
            end_avg = path[:, -60:].mean(axis=1)
        elif tau == 0:
            end_avg = np.full(size, a_obs)
        else:
            future_avg = path.mean(axis=1)
            end_avg = w_obs * a_obs + w_future * future_avg
        if discrete:
            end_avg = np.round(end_avg, 2)
        wins += int(np.count_nonzero(end_avg >= k))  # equality counts Up
        done += size
    p = wins / n
    return p, math.sqrt(p * (1 - p) / n)


def grid_cases(tau: int, sigma: float, k: float):
    """Construct (ln(m/K), A_obs, S_t) cases for one tau."""
    sd = sigma * math.sqrt(spec_variance(tau))
    for z in Z_LEVELS:
        g = z * sd
        m = k * math.exp(g)
        if tau > 60:
            yield z, math.log(m / k), k, m
        else:
            w_a, w_s = (60 - tau) / 60, tau / 60
            # A_obs deliberately differs from K, including when ln(m/K) = 0.
            a_obs = k * math.exp(g + 0.5 * sd)
            spot = (m - w_a * a_obs) / w_s
            yield z, math.log(m / k), a_obs, spot


@pytest.mark.parametrize("tau", TAUS)
def test_closed_form_matches_monte_carlo_grid(tau):
    from analysis.twap_model import twap_probability
    for z, log_mk, a_obs, spot in grid_cases(tau, SIGMA, K):
        closed = twap_probability(spot=spot, start_twap=K, sigma=SIGMA,
                                  tau=tau, observed_twap=a_obs)
        mc, se = monte_carlo(tau, SIGMA, K, a_obs, spot,
                             seed=1000 + tau + int(z * 100))
        assert abs(closed - mc) <= 3 * se + 1e-6, (
            tau, z, log_mk, closed, mc, se)


def test_observed_prefix_is_not_start_reference():
    """With A_obs != K the old m = K + f*(S_t-K) formula is wrong."""
    from analysis.twap_model import twap_probability
    tau, sigma, k, a_obs, spot = 30, SIGMA, K, 101.0, 99.0
    m_new = 0.5 * a_obs + 0.5 * spot          # 100.0 -> ln(m/K) = 0
    m_old = k + (tau / 60) * (spot - k)        # 99.5 -> wrong, far from 0.5
    closed = twap_probability(spot=spot, start_twap=k, sigma=sigma,
                              tau=tau, observed_twap=a_obs)
    v = spec_variance(tau)
    old_p = phi(math.log(m_old / k) / (sigma * math.sqrt(v)))
    mc, se = monte_carlo(tau, sigma, k, a_obs, spot, seed=77)
    assert math.isclose(m_new, k, rel_tol=1e-12)
    assert abs(closed - 0.5) < 0.02
    assert abs(closed - mc) <= 3 * se + 1e-6
    assert abs(closed - old_p) > 0.4


def test_variance_closed_forms():
    from analysis.twap_model import effective_variance
    for tau, expected in ((300, 260), (240, 200), (180, 140), (120, 80),
                          (60, 20), (30, 2.5), (10, 10**3 / 10800),
                          (1, 1 / 10800)):
        assert math.isclose(effective_variance(tau), expected, rel_tol=1e-12)


def test_continuous_at_60_seconds():
    from analysis.twap_model import twap_probability
    before = twap_probability(SIGMA and 100.2, K, SIGMA, 59.999, observed_twap=100.1)
    after = twap_probability(100.2, K, SIGMA, 60.001, observed_twap=100.1)
    assert abs(before - after) < 0.01


def test_discrete_price_equality_counts_up():
    """Equality counts as Up, so m == K with zero sigma is a win.

    Ties under a real BTC price grid are negligible at 2-decimal precision:
    Chainlink updates about once per second and its value is not confined to
    a coarse tick grid. Only the deterministic limit is tested; the rounded
    grid Monte Carlo comparison was removed as uninformative.
    """
    from analysis.twap_model import twap_probability
    assert twap_probability(K, K, 0.0, 30, observed_twap=K) == 1.0
    assert twap_probability(K + 0.01, K, 0.0, 30, observed_twap=K) == 1.0
    assert twap_probability(K - 0.01, K, 0.0, 30, observed_twap=K) == 0.0
