import sys
import time
from datetime import date, datetime, timedelta, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests

pytest.importorskip("pyspark")  # base.py importe pyspark.sql.types au chargement

from pfe.common.config import Settings  # noqa: E402
from pfe.common.retry import SchemaDrift  # noqa: E402
from pfe.ingestion import sources  # noqa: E402

UTC = timezone.utc
NEXT_CURSOR = "tok"  # curseur de pagination simulé


def _settings(**overrides):
    values = {
        "tickers": ("AAPL", "MSFT"),
        "finnhub_key": "fh",
        "alpaca_key": "ak",
        "alpaca_secret": "as",
        "alpaca_feed": "iex",
        "newsapi_key": "",
        "kafka_password": "",
        "sec_user_agent": "pfe test@example.com",
    }
    values.update(overrides)
    return Settings(**values)


class _Http:
    """Remplace pfe.ingestion.sources.get_json : le handler renvoie (ou, si exception, lève) la réponse."""

    def __init__(self, handler):
        self.handler = handler
        self.calls = []

    def __call__(self, session, url, *, params=None, headers=None, timeout=30):
        self.calls.append({"url": url, "params": params, "headers": headers})
        out = self.handler(url, params, headers)
        if isinstance(out, Exception):
            raise out
        return out


@pytest.fixture
def sleeps(monkeypatch):
    """Neutralise time.sleep et enregistre les durées demandées."""
    recorded = []
    monkeypatch.setattr(time, "sleep", recorded.append)
    return recorded


# --------------------------------------------------------------------------- FinnhubNews


def test_finnhub_news_fetch_tags_symbol_and_skips_unexpected_payload(monkeypatch, caplog):
    def handler(url, params, headers):
        if params["symbol"] == "AAPL":
            return [{"id": 1, "headline": "a", "datetime": 1_767_623_400}, {"id": 2}]
        return {"error": "limite atteinte"}  # pas une liste

    http = _Http(handler)
    monkeypatch.setattr(sources, "get_json", http)
    src = sources.FinnhubNews(_settings())
    with caplog.at_level("WARNING"):
        rows = list(src.fetch(datetime(2026, 1, 5, tzinfo=UTC), datetime(2026, 1, 6, tzinfo=UTC)))
    assert [r["id"] for r in rows] == [1, 2]
    assert all(r["_symbol"] == "AAPL" for r in rows)
    assert http.calls[0]["params"] == {"symbol": "AAPL", "from": "2026-01-05", "to": "2026-01-06"}
    assert http.calls[0]["headers"] == {"X-Finnhub-Token": "fh"}  # jeton dans l'en-tête, pas dans l'URL
    assert "MSFT" in caplog.text


def test_finnhub_news_to_record():
    raw = {"id": 42, "headline": "h", "datetime": 1_767_623_400, "_symbol": "AAPL"}
    rec = sources.FinnhubNews(_settings()).to_record(raw)
    assert (rec.source, rec.record_id, rec.symbol) == ("finnhub_news", "42:AAPL", "AAPL")
    assert rec.published_utc == datetime.fromtimestamp(1_767_623_400, tz=UTC)
    assert pd.isna(rec.updated_utc)
    assert rec.payload is raw


def test_check_schema_accepts_complete_payload_and_names_missing_keys():
    src = sources.FinnhubNews(_settings())
    src.check_schema({"id": 1, "headline": "h", "datetime": 1, "champ_en_plus": 0})
    with pytest.raises(SchemaDrift, match="datetime"):
        src.check_schema({"id": 1, "headline": "h"})


# --------------------------------------------------------------------------- FinnhubSentiment


def test_finnhub_sentiment_skips_failures_and_empty_answers(monkeypatch, sleeps):
    answers = {"AAPL": {"sentiment": {"bullishPercent": 0.6}}, "MSFT": RuntimeError("boom"), "NVDA": {}}
    http = _Http(lambda url, params, headers: answers[params["symbol"]])
    monkeypatch.setattr(sources, "get_json", http)
    src = sources.FinnhubSentiment(_settings(tickers=("AAPL", "MSFT", "NVDA")))
    rows = list(src.fetch(None, None))
    assert len(rows) == 1
    assert rows[0]["_symbol"] == "AAPL" and "_asof" in rows[0]
    assert sleeps == [sources.FinnhubSentiment.MIN_GAP] * 3  # pause après chaque appel, même en échec


def test_finnhub_sentiment_to_record_is_one_snapshot_per_day():
    raw = {"_symbol": "AAPL", "_asof": "2026-01-05T15:00:00+00:00"}
    rec = sources.FinnhubSentiment(_settings()).to_record(raw)
    assert rec.record_id == "AAPL:20260105"
    assert rec.published_utc.hour == 15


# --------------------------------------------------------------------------- AlpacaNews


def test_alpaca_news_follows_page_tokens(monkeypatch):
    pages = [
        {"news": [{"id": 1}, {"id": 2}], "next_page_token": NEXT_CURSOR},
        {"news": [{"id": 3}], "next_page_token": None},
    ]
    http = _Http(lambda url, params, headers: pages.pop(0))
    monkeypatch.setattr(sources, "get_json", http)
    src = sources.AlpacaNews(_settings())
    out = list(src.fetch(datetime(2026, 1, 5, tzinfo=UTC), datetime(2026, 1, 6, tzinfo=UTC)))
    assert [n["id"] for n in out] == [1, 2, 3]
    first, second = http.calls[0]["params"], http.calls[1]["params"]
    assert "page_token" not in first and second["page_token"] == NEXT_CURSOR
    assert first["symbols"] == "AAPL,MSFT" and first["sort"] == "asc"
    assert http.calls[0]["headers"] == {"APCA-API-KEY-ID": "ak", "APCA-API-SECRET-KEY": "as"}


def test_alpaca_news_without_end_date_and_without_news(monkeypatch):
    http = _Http(lambda url, params, headers: {})
    monkeypatch.setattr(sources, "get_json", http)
    src = sources.AlpacaNews(_settings())
    assert list(src.fetch(datetime(2026, 1, 5, tzinfo=UTC), None)) == []
    assert len(http.calls) == 1


def test_alpaca_news_to_record_with_and_without_update_time():
    src = sources.AlpacaNews(_settings())
    rec = src.to_record({"id": 99, "created_at": "2026-01-05T14:30:00Z"})
    assert rec.record_id == "99" and rec.symbol is None
    assert rec.published_utc.hour == 14
    assert pd.isna(rec.updated_utc)
    rec = src.to_record(
        {"id": 99, "created_at": "2026-01-05T14:30:00Z", "updated_at": "2026-01-05T15:00:00Z"}
    )
    assert rec.updated_utc.hour == 15


# --------------------------------------------------------------------------- EdgarForm8K

CIK_URL = sources.EdgarForm8K.URL


def _edgar_handler(url, params, headers):
    if url == CIK_URL:
        return {"0": {"ticker": "AAPL", "cik_str": 320193, "title": "Apple"}}
    assert url == "https://data.sec.gov/submissions/CIK0000320193.json"
    return {
        "filings": {
            "recent": {
                "form": ["8-K", "10-Q", "8-K"],
                "accessionNumber": ["0001-26-000001", "0001-26-000002", "0001-25-000009"],
                "acceptanceDateTime": [
                    "2026-01-05T14:30:00.000Z",
                    "2026-01-06T10:00:00.000Z",
                    "2025-11-01T10:00:00.000Z",
                ],
            }
        }
    }


def test_edgar_cik_map_is_zero_padded(monkeypatch):
    monkeypatch.setattr(sources, "get_json", _Http(_edgar_handler))
    assert sources.EdgarForm8K(_settings())._cik_map() == {"AAPL": "0000320193"}


def test_edgar_fetch_keeps_only_8k_inside_the_window(monkeypatch, sleeps, caplog):
    http = _Http(_edgar_handler)
    monkeypatch.setattr(sources, "get_json", http)
    src = sources.EdgarForm8K(_settings())  # MSFT n'a pas de CIK dans la réponse simulée
    with caplog.at_level("WARNING"):
        rows = list(src.fetch(datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 2, 1, tzinfo=UTC)))
    assert [r["accessionNumber"] for r in rows] == ["0001-26-000001"]
    assert rows[0]["_symbol"] == "AAPL" and rows[0]["_cik"] == "0000320193"
    assert all(c["headers"] == {"User-Agent": "pfe test@example.com"} for c in http.calls)
    assert "MSFT" in caplog.text
    assert sleeps == [0.15]  # une seule pause : MSFT est ignoré avant l'appel


def test_edgar_to_record():
    raw = {
        "_cik": "0000320193",
        "_symbol": "AAPL",
        "accessionNumber": "0001-26-000001",
        "acceptanceDateTime": "2026-01-05T14:30:00.000Z",
    }
    rec = sources.EdgarForm8K(_settings()).to_record(raw)
    assert rec.record_id == "0000320193:0001-26-000001"
    assert rec.symbol == "AAPL" and rec.published_utc.hour == 14


# --------------------------------------------------------------------------- GdeltDoc


class _Resp:
    def __init__(self, status=200, payload=None, headers=None, not_json=False):
        self.status_code = status
        self.payload = payload
        self.headers = headers or {}
        self.not_json = not_json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}", response=self)

    def json(self):
        if self.not_json:
            raise ValueError("pas du JSON")
        return self.payload


class _Session:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=30):
        self.calls.append((url, params))
        return self.responses.pop(0)


@pytest.fixture
def gdelt(monkeypatch, sleeps):
    monkeypatch.setattr(sources.random, "random", lambda: 0.0)  # attente déterministe
    return sources.GdeltDoc(_settings())


def test_gdelt_get_returns_json(gdelt):
    gdelt.http = _Session(_Resp(200, {"articles": [1]}))
    assert gdelt._get({"q": 1}) == {"articles": [1]}


def test_gdelt_get_honors_retry_after_on_429(gdelt, sleeps):
    gdelt.http = _Session(_Resp(429, headers={"Retry-After": "2"}), _Resp(200, {"ok": 1}))
    assert gdelt._get({}) == {"ok": 1}
    assert sleeps == [2.0]


def test_gdelt_get_uses_exponential_backoff_without_retry_after(gdelt, sleeps):
    gdelt.http = _Session(_Resp(429), _Resp(429), _Resp(200, {"ok": 1}))
    assert gdelt._get({}) == {"ok": 1}
    assert sleeps == [6.0, 12.0]


def test_gdelt_get_returns_empty_dict_when_answer_is_not_json(gdelt):
    gdelt.http = _Session(_Resp(200, not_json=True))
    assert gdelt._get({}) == {}


def test_gdelt_get_gives_up_after_max_tries(gdelt, sleeps):
    gdelt.http = _Session(*[_Resp(429) for _ in range(gdelt.MAX_TRIES)])
    with pytest.raises(RuntimeError, match="429 persistant"):
        gdelt._get({})
    assert sleeps == [6.0, 12.0, 24.0, 48.0, 96.0, 120.0]  # plafonné à 120 s


def test_gdelt_get_raises_http_errors(gdelt):
    gdelt.http = _Session(_Resp(500))
    with pytest.raises(requests.HTTPError):
        gdelt._get({})


def test_gdelt_fetch_builds_utc_window_and_yields_articles(gdelt, sleeps):
    captured = {}

    def fake_get(params):
        captured.update(params)
        return {"articles": [{"url": "u1"}, {"url": "u2"}]}

    gdelt._get = fake_get
    est = timezone(timedelta(hours=-5))
    out = list(gdelt.fetch(datetime(2026, 1, 5, 9, 30, tzinfo=est), datetime(2026, 1, 5, 15, 0, tzinfo=UTC)))
    assert [a["url"] for a in out] == ["u1", "u2"]
    assert captured["startdatetime"] == "20260105143000"  # converti en UTC
    assert captured["enddatetime"] == "20260105150000"
    assert captured["mode"] == "artlist" and captured["maxrecords"] == 250
    assert sleeps == [gdelt.MIN_GAP]


def test_gdelt_fetch_never_asks_for_a_future_window(gdelt):
    captured = {}
    gdelt._get = lambda params: captured.update(params) or {}
    now = datetime.now(UTC)
    assert list(gdelt.fetch(now - timedelta(hours=1), now + timedelta(days=3))) == []
    end = datetime.strptime(captured["enddatetime"], "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    assert end <= datetime.now(UTC) + timedelta(seconds=1)


def test_gdelt_to_record():
    raw = {"url": "https://exemple.org/a", "title": "t", "seendate": "20260105T143000Z"}
    rec = sources.GdeltDoc(_settings()).to_record(raw)
    assert rec.record_id == "https://exemple.org/a" and rec.symbol is None
    assert (rec.published_utc.hour, rec.published_utc.minute) == (14, 30)


# --------------------------------------------------------------------------- AlpacaBars1m


def test_alpaca_bars_paginate_per_symbol_and_tag_the_symbol(monkeypatch):
    def handler(url, params, headers):
        if params["symbols"] == "AAPL" and "page_token" not in params:
            return {"bars": {"AAPL": [{"t": "2026-01-05T14:30:00Z", "c": 1.0}]}, "next_page_token": "p2"}
        if params["symbols"] == "AAPL":
            return {"bars": {"AAPL": [{"t": "2026-01-05T14:31:00Z", "c": 1.1}]}, "next_page_token": None}
        return {"bars": None, "next_page_token": None}  # MSFT : aucune barre

    http = _Http(handler)
    monkeypatch.setattr(sources, "get_json", http)
    src = sources.AlpacaBars1m(_settings())
    out = list(src.fetch(datetime(2026, 1, 5, tzinfo=UTC), datetime(2026, 1, 6, tzinfo=UTC)))
    assert [(b["_symbol"], b["t"]) for b in out] == [
        ("AAPL", "2026-01-05T14:30:00Z"),
        ("AAPL", "2026-01-05T14:31:00Z"),
    ]
    assert len(http.calls) == 3
    params = http.calls[0]["params"]
    assert (params["timeframe"], params["adjustment"], params["feed"]) == ("1Min", "raw", "iex")


def test_alpaca_bars_to_record():
    raw = {"_symbol": "AAPL", "t": "2026-01-05T14:30:00Z"}
    rec = sources.AlpacaBars1m(_settings()).to_record(raw)
    assert rec.record_id == "AAPL:2026-01-05T14:30:00Z"
    assert rec.symbol == "AAPL" and rec.published_utc.minute == 30


# --------------------------------------------------------------------------- YahooDaily


def _yahoo_frame(index):
    return pd.DataFrame(
        {
            "Open": [10.0, float("nan")],
            "Close": [11.0, 12.0],
            "Volume": [1000, 2000],
            "Dividends": [0.0, 0.5],
            "Stock Splits": [0.0, 0.0],
        },
        index=index,
    )


@pytest.mark.parametrize(
    "index, first_ts",
    [
        (pd.DatetimeIndex(["2026-01-05", "2026-01-06"], tz="America/New_York"), "2026-01-05T05:00:00+00:00"),
        (pd.DatetimeIndex(["2026-01-05", "2026-01-06"]), "2026-01-05T00:00:00+00:00"),  # index sans fuseau
    ],
)
def test_yahoo_fetch_converts_rows_to_utc_dicts(monkeypatch, index, first_ts):
    fake_yf = MagicMock()
    fake_yf.Ticker.return_value.history.return_value = _yahoo_frame(index)
    monkeypatch.setitem(sys.modules, "yfinance", fake_yf)
    src = sources.YahooDaily(_settings(tickers=("AAPL",)))
    out = list(src.fetch(datetime(2026, 1, 5, tzinfo=UTC), datetime(2026, 1, 6, tzinfo=UTC)))
    assert len(out) == 2
    assert out[0]["_symbol"] == "AAPL" and out[0]["_ts"] == first_ts
    assert out[0]["Open"] == 10.0 and out[1]["Open"] is None  # NaN -> None
    kwargs = fake_yf.Ticker.return_value.history.call_args.kwargs
    assert kwargs["start"] == date(2026, 1, 5)
    assert kwargs["end"] == date(2026, 1, 7)  # jour de fin + 1 (borne exclusive)
    assert kwargs["auto_adjust"] is False and kwargs["actions"] is True


def test_yahoo_to_record():
    rec = sources.YahooDaily(_settings()).to_record({"_symbol": "AAPL", "_ts": "2026-01-05T05:00:00+00:00"})
    assert rec.record_id == "AAPL:2026-01-05T05:00:00+00:00"
    assert rec.published_utc.hour == 5


# --------------------------------------------------------------------------- REGISTRY


def test_registry_exposes_every_source_under_its_name():
    assert set(sources.REGISTRY) == {
        "finnhub_news",
        "finnhub_sentiment",
        "alpaca_news",
        "sec_8k",
        "gdelt",
        "alpaca_bars_1m",
        "yahoo_daily",
    }
    assert all(cls.name == key for key, cls in sources.REGISTRY.items())
    bars = {key for key, cls in sources.REGISTRY.items() if cls.bronze_table == "bronze.raw_bars"}
    assert bars == {"alpaca_bars_1m", "yahoo_daily"}
