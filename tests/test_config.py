import sys
from dataclasses import FrozenInstanceError

import pytest

from pfe.common.config import Settings, _secret, get_settings, get_symbols


@pytest.fixture(autouse=True)
def _isolated_environment(monkeypatch):
    """Ni .env local ni secrets Databricks : seuls les variables posées par le test comptent."""
    monkeypatch.setitem(sys.modules, "dotenv", None)
    monkeypatch.setitem(sys.modules, "pyspark.dbutils", None)


def test_default_settings(monkeypatch):
    for var in ("PFE_CATALOG", "TICKERS", "ALPACA_FEED", "SEC_USER_AGENT", "KAFKA_BOOTSTRAP"):
        monkeypatch.delenv(var, raising=False)
    s = get_settings()
    assert s.catalog == "pfe_dev"
    assert s.alpaca_feed == "iex"
    assert s.kafka_bootstrap == "localhost:9092"
    assert s.overlap_minutes == 60
    assert "AAPL" in s.tickers and "SPY" in s.tickers
    assert len(s.tickers) == len(set(s.tickers))  # pas de doublon dans la liste par défaut


def test_environment_overrides_settings(monkeypatch):
    monkeypatch.setenv("PFE_CATALOG", "pfe_prod")
    monkeypatch.setenv("TICKERS", "aapl, msft ,nvda")
    monkeypatch.setenv("ALPACA_FEED", "sip")
    s = Settings()
    assert s.catalog == "pfe_prod"
    assert s.tickers == ("aapl", "msft", "nvda")  # espaces retirés
    assert s.alpaca_feed == "sip"


def test_secrets_are_read_from_environment(monkeypatch):
    monkeypatch.setenv("FINNHUB_API_KEY", "fh-123")
    monkeypatch.setenv("ALPACA_KEY_ID", "key")
    monkeypatch.setenv("ALPACA_SECRET", "secret")
    s = Settings()
    assert (s.finnhub_key, s.alpaca_key, s.alpaca_secret) == ("fh-123", "key", "secret")


def test_secret_prefers_environment(monkeypatch):
    monkeypatch.setenv("PFE_TEST_SECRET", "abc")
    assert _secret("PFE_TEST_SECRET", "defaut") == "abc"


def test_missing_secret_returns_default(monkeypatch):
    monkeypatch.delenv("PFE_TEST_SECRET", raising=False)
    assert _secret("PFE_TEST_SECRET") == ""
    assert _secret("PFE_TEST_SECRET", "par-defaut") == "par-defaut"


def test_settings_are_immutable():
    with pytest.raises(FrozenInstanceError):
        Settings().catalog = "autre"


def test_get_symbols_reads_yaml(tmp_path):
    pytest.importorskip("yaml")
    f = tmp_path / "tickers.yml"
    f.write_text("tickers:\n  - symbol: AAPL\n  - symbol: MSFT\n", encoding="utf-8")
    assert get_symbols(str(f)) == ["AAPL", "MSFT"]


def test_get_symbols_empty_file(tmp_path):
    pytest.importorskip("yaml")
    f = tmp_path / "vide.yml"
    f.write_text("", encoding="utf-8")
    assert get_symbols(str(f)) == []
