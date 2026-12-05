import numpy as np
import pandas as pd
import pytest

from pfe.ml.anomaly import _robust_z, detect, features

SPIKE = 900  # position de la barre anormale (dans la partie « test » : après 60 % des lignes)


def _bars(n=1000, seed=0):
    rng = np.random.default_rng(seed)
    idx = pd.date_range("2026-01-05 14:30", periods=n, freq="1min", tz="UTC")
    steps = rng.normal(0, 0.05, n)
    steps[SPIKE] = 5.0  # saut de prix isolé
    close = 100 + np.cumsum(steps)
    high = close + rng.uniform(0.01, 0.05, n)
    low = close - rng.uniform(0.01, 0.05, n)
    volume = rng.integers(1_000, 2_000, n).astype(float)
    volume[SPIKE] = 500_000.0  # volume anormal
    high[SPIKE] += 3.0  # amplitude anormale
    return pd.DataFrame({"close": close, "high": high, "low": low, "volume": volume}, index=idx)


def _news(*timestamps):
    return pd.Series(pd.to_datetime(list(timestamps), utc=True))


def test_robust_z_of_constant_series_is_nan():
    assert _robust_z(pd.Series([1.0] * 50), 20).isna().all()


def test_robust_z_flags_an_outlier():
    s = pd.Series(np.random.default_rng(1).normal(size=200))
    s.iloc[150] = 50.0
    assert abs(_robust_z(s, 50).iloc[150]) > 10


def test_features_columns_and_no_missing_values():
    f = features(_bars())
    assert list(f.columns) == ["ret", "z_ret", "z_vol", "z_range"]
    assert not f.isna().any().any()
    assert 0 < len(f) < 1000  # les premières barres servent à chauffer les fenêtres


def test_features_are_independent_of_input_order():
    bars = _bars()
    assert features(bars.iloc[::-1]).index.equals(features(bars).index)


def test_detect_flags_the_spike_as_unexplained_without_news():
    pytest.importorskip("sklearn")
    bars = _bars()
    out = detect(bars, _news())
    row = out.loc[bars.index[SPIKE]]
    assert bool(row["is_anomaly"]) is True
    assert row["anomaly_type"] == "inexpliquee"
    assert not out["explained_by_news"].any()


def test_detect_scores_only_the_test_part():
    pytest.importorskip("sklearn")
    bars = _bars()
    n_features = len(features(bars))
    out = detect(bars, _news())
    assert len(out) == n_features - int(n_features * 0.6)
    assert set(out["anomaly_type"]) <= {"normal", "inexpliquee", "expliquee"}


@pytest.mark.parametrize(
    "offset, explained",
    [
        ("-2min", True),  # nouvelle juste avant la barre
        ("-14min", True),  # limite basse de la fenêtre (-15 min)
        ("3min", True),  # nouvelle juste après (fenêtre +5 min)
        ("10min", False),  # trop tard
        ("-30min", False),  # trop tôt
    ],
)
def test_news_window_decides_whether_the_anomaly_is_explained(offset, explained):
    pytest.importorskip("sklearn")
    bars = _bars()
    t = bars.index[SPIKE]
    out = detect(bars, _news(t + pd.Timedelta(offset)))
    row = out.loc[t]
    assert bool(row["explained_by_news"]) is explained
    assert row["anomaly_type"] == ("expliquee" if explained else "inexpliquee")


def test_news_never_explains_a_normal_bar():
    pytest.importorskip("sklearn")
    bars = _bars()
    out = detect(bars, _news(*bars.index[700:900:5]))
    normal = out[~out["is_anomaly"]]
    assert not normal["explained_by_news"].any()
    assert (normal["anomaly_type"] == "normal").all()
