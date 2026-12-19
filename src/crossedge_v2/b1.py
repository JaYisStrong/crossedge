"""Continuous-time B1 fair-value pricer for BTC 5-minute Up/Down markets.

Frozen D7 convention: arithmetic-Brownian approximation around the current
spot with zero drift and per-second standard deviation ``sigma_s * S_t``.
With ``tau = T_close - t`` seconds remaining and ``A`` the already observed
price integral over the elapsed part of the final 60-second window:

* ``0 <= tau <= 60``:
  ``mean = (A + S_t * tau) / 60``
  ``variance = (sigma_s * S_t)^2 * tau^3 / 10800``
* ``tau > 60``:
  ``mean = S_t``
  ``variance = (sigma_s * S_t)^2 * (tau - 40)``
* ``z = (mean - K) / sqrt(variance)``, ``P(Up) = Phi(z)``.

This replaces the legacy log-arithmetic B1 shortcut. No future observations
enter the calculation; every argument must be known at prediction time.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

__all__ = ["B1Result", "normal_cdf", "b1_details", "b1_probability"]


@dataclass(frozen=True)
class B1Result:
    probability_up: float
    mean: float
    variance: float
    z: float | None
    formula_region: str
    deterministic: bool
    tau_seconds: float


def _finite(value: object, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def normal_cdf(z: float) -> float:
    if math.isnan(z):
        raise ValueError("z must not be NaN")
    if z == math.inf:
        return 1.0
    if z == -math.inf:
        return 0.0
    probability = 0.5 * (1.0 + math.erf(float(z) / math.sqrt(2.0)))
    return min(1.0, max(0.0, probability))


def b1_details(
    spot: float,
    strike: float,
    tau_seconds: float,
    per_second_volatility: float,
    observed_integral: float = 0.0,
    equality_resolves_up: bool = True,
) -> B1Result:
    """Return mean, variance, z and Up probability under frozen D7."""
    spot_v = _finite(spot, "spot")
    strike_v = _finite(strike, "strike")
    tau = _finite(tau_seconds, "tau_seconds")
    sigma = _finite(per_second_volatility, "per_second_volatility")
    integral = _finite(observed_integral, "observed_integral")
    if spot_v <= 0.0 or strike_v <= 0.0:
        raise ValueError("spot and strike must be positive")
    if tau < 0.0:
        raise ValueError("tau_seconds must be non-negative")
    if sigma < 0.0:
        raise ValueError("per_second_volatility must be non-negative")
    if integral < 0.0:
        raise ValueError("observed_integral must be non-negative")
    if not isinstance(equality_resolves_up, bool):
        raise ValueError("equality_resolves_up must be boolean")
    if tau > 60.0 and integral != 0.0:
        raise ValueError("observed_integral must be zero when the closing window has not started")

    diffusion = sigma * spot_v
    if tau > 60.0:
        region = "pre_window"
        mean = spot_v
        variance = (diffusion ** 2) * (tau - 40.0)
    else:
        region = "in_window"
        mean = (integral + spot_v * tau) / 60.0
        variance = (diffusion ** 2) * (tau ** 3) / 10800.0

    if variance <= 0.0:
        if mean > strike_v:
            outcome = 1.0
        elif mean < strike_v:
            outcome = 0.0
        else:
            outcome = 1.0 if equality_resolves_up else 0.0
        return B1Result(outcome, mean, 0.0, None, region, True, tau)

    z = (mean - strike_v) / math.sqrt(variance)
    return B1Result(normal_cdf(z), mean, variance, z, region, False, tau)


def b1_probability(
    spot: float,
    strike: float,
    tau_seconds: float,
    per_second_volatility: float,
    observed_integral: float = 0.0,
    equality_resolves_up: bool = True,
) -> float:
    return b1_details(
        spot, strike, tau_seconds, per_second_volatility,
        observed_integral=observed_integral,
        equality_resolves_up=equality_resolves_up,
    ).probability_up
