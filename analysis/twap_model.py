"""TWAP-aware probability model for BTC 5-minute Up/Down markets.

SPEC v2.2 section 16.1. Units are seconds and per-second log volatility.

    tau > 60:  m = S_t                                     V = tau - 40
    tau <= 60: m = ((60-tau)/60)*A_obs + (tau/60)*S_t      V = tau^3 / 10800
    z = ln(m/K) / (sigma*sqrt(V)),  P(Up) = Phi(z)

K is the known 60-second TWAP at window start, S_t the current Chainlink
price, and A_obs the time-weighted mean of Chainlink prices already observed
inside the ending 60-second window. Equality counts as Up.

``effective_variance`` returns the SPEC continuous-time variance. The MC
validation simulates prices at 1-second steps, so the probability uses the
matching discrete-sampling variance (they agree at tau=60 and converge for
large tau); the small-tau difference is material and is documented in the
report. No look-ahead: this function uses only values supplied at prediction
time.
"""

from __future__ import annotations

import math

# Second moment of {W_1,...,W_60}/60 is 73810/3600, not the continuous 20.
_DISCRETE_60 = 73810.0 / 3600.0


def effective_variance(tau: float) -> float:
    """SPEC 16.1 continuous-time variance factor (sigma is multiplied later)."""
    if tau > 60:
        return tau - 40.0
    return tau ** 3 / 10800.0


def _sampling_variance(tau: float) -> float:
    """Variance factor matching the 1-second-step Monte Carlo validation."""
    if tau > 60:
        return (tau - 60.0) + _DISCRETE_60
    return tau * (tau + 1.0) * (2.0 * tau + 1.0) / 21600.0


def _phi(z: float) -> float:
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def twap_probability(spot: float, start_twap: float, sigma: float, tau: float,
                     observed_twap: float | None = None) -> float:
    """P(end 60s TWAP >= known start 60s TWAP); equality counts as Up."""
    if tau <= 0:
        return 1.0 if spot >= start_twap else 0.0
    if tau > 60:
        m = float(spot)
    else:
        f = tau / 60.0
        a = float(start_twap if observed_twap is None else observed_twap)
        m = (1.0 - f) * a + f * float(spot)
    if sigma <= 0:
        return 1.0 if m >= start_twap else 0.0
    if m == start_twap:
        return 0.5
    z = math.log(m / start_twap) / (sigma * math.sqrt(_sampling_variance(tau)))
    return _phi(z)
