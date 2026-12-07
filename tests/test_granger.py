import numpy as np
import pandas as pd
import pytest

from pfe.ml.granger import _stationary, granger_pair


def _series(n=500, seed=0):
    """La volatilité dépend du sentiment de la période précédente (causalité sent -> vol)."""
    rng = np.random.default_rng(seed)
    sent = pd.Series(rng.normal(size=n))
    vol = 0.8 * sent.shift(1).fillna(0) + 0.3 * pd.Series(rng.normal(size=n))
    return sent, vol


def test_stationary_series_is_left_unchanged():
    pytest.importorskip("statsmodels")
    s = pd.Series(np.random.default_rng(0).normal(size=300))
    assert len(_stationary(s)) == 300


def test_granger_pair_output_structure():
    pytest.importorskip("statsmodels")
    sent, vol = _series()
    out = granger_pair(sent, vol, max_lag=3)
    assert list(out.columns) == ["cause", "effect", "lag", "p_value", "p_bonf"]
    assert len(out) == 6  # 2 sens x 3 lags
    assert set(zip(out["cause"], out["effect"], strict=True)) == {("sent", "vol"), ("vol", "sent")}
    assert sorted(out["lag"].unique().tolist()) == [1, 2, 3]
    assert (out["p_bonf"] >= out["p_value"]).all()
    assert (out["p_bonf"] <= 1.0).all()


def test_granger_detects_the_lagged_effect_of_sentiment_on_volatility():
    pytest.importorskip("statsmodels")
    sent, vol = _series()
    out = granger_pair(sent, vol, max_lag=3)
    forward = out[(out["cause"] == "sent") & (out["effect"] == "vol") & (out["lag"] == 1)]
    assert forward["p_value"].iloc[0] < 0.01
