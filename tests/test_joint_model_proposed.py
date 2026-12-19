"""Proposed tests for the joint (c, eta) model — NOT fitted yet.

Written first per the critical-task rule. Tests import the proposed function
lazily and are xfailed until analysis/joint_model.py exists. All expected
values are hand-worked. V is passed explicitly so the arithmetic is checkable:

    z = (m - K) / sqrt(c^2 * sigma^2 * S^2 * V + eta^2)
    P(Up) = Phi(z), equality counts Up; V = 0 is deterministic.
"""

from __future__ import annotations

import math

import pytest

PHI = lambda z: 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


@pytest.mark.xfail(reason="joint (c, eta) model not implemented yet")
def test_eta_zero_reduces_to_c_scaled_current_model():
    from analysis.joint_model import joint_probability
    # (101-100) / (2*0.01*100*1) = 1/2 = 0.5
    got = joint_probability(m=101.0, k=100.0, sigma=0.01, spot=100.0,
                            V=1.0, c=2.0, eta=0.0)
    assert math.isclose(got, PHI(0.5), rel_tol=1e-12)
    # Approximate equivalence to the log-form current model with scaled sigma.
    log_z = math.log(101.0 / 100.0) / (2.0 * 0.01 * math.sqrt(1.0))
    assert abs(got - PHI(log_z)) < 0.002


@pytest.mark.xfail(reason="joint (c, eta) model not implemented yet")
def test_eta_dominates_when_variance_is_tiny():
    from analysis.joint_model import joint_probability
    # c^2 sigma^2 S^2 V = 4 * 1e-6 * 1e4 * 1e-8 = 4e-10; eta=1 dominates.
    got = joint_probability(m=100.5, k=100.0, sigma=0.001, spot=100.0,
                            V=1e-8, c=2.0, eta=1.0)
    assert math.isclose(got, PHI(0.5), rel_tol=1e-6)
    assert abs(got - PHI(0.5)) < abs(got - 1.0)


@pytest.mark.xfail(reason="joint (c, eta) model not implemented yet")
def test_v_zero_is_deterministic_with_equality_up():
    from analysis.joint_model import joint_probability
    assert joint_probability(m=100.01, k=100.0, sigma=0.01, spot=100.01,
                             V=0.0, c=3.0, eta=5.0) == 1.0
    assert joint_probability(m=99.99, k=100.0, sigma=0.01, spot=99.99,
                             V=0.0, c=3.0, eta=5.0) == 0.0
    assert joint_probability(m=100.0, k=100.0, sigma=0.01, spot=100.0,
                             V=0.0, c=3.0, eta=5.0) == 1.0
    assert joint_probability(m=101.0, k=100.0, sigma=0.01, spot=101.0,
                             V=0.0, c=3.0, eta=0.0) == 1.0


@pytest.mark.xfail(reason="joint (c, eta) model not implemented yet")
def test_eta_pulls_extreme_probabilities_toward_half():
    from analysis.joint_model import joint_probability
    # eta=0: denominator = 1*0.01*100*1 = 1 -> z = 1 -> Phi(1)=0.8413
    # eta=0.5: denominator = sqrt(1+0.25) -> z = 0.8944 -> Phi=0.8144
    sharp = joint_probability(m=101.0, k=100.0, sigma=0.01, spot=100.0,
                              V=1.0, c=1.0, eta=0.0)
    noisy = joint_probability(m=101.0, k=100.0, sigma=0.01, spot=100.0,
                              V=1.0, c=1.0, eta=0.5)
    assert math.isclose(sharp, PHI(1.0), rel_tol=1e-12)
    assert sharp > noisy > 0.5
