import time

import pytest
import requests

from pfe.common.retry import QuotaExceeded, SchemaDrift, _retryable, get_json


@pytest.fixture(autouse=True)
def _no_real_sleep(monkeypatch):
    """Les attentes du backoff (1 à 16 s) seraient réelles : on les neutralise."""
    monkeypatch.setattr(time, "sleep", lambda _s: None)


class _Resp:
    def __init__(self, status=200, payload=None, headers=None):
        self.status_code = status
        self._payload = payload
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}", response=self)

    def json(self):
        return self._payload


class _Session:
    """Faux requests.Session : renvoie (ou lève) les résultats fournis, dans l'ordre."""

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0

    def get(self, url, params=None, headers=None, timeout=30):
        self.calls += 1
        out = self.outcomes.pop(0)
        if isinstance(out, Exception):
            raise out
        return out


def test_returns_json_on_success():
    s = _Session(_Resp(200, {"ok": True}))
    assert get_json(s, "https://api.test/x") == {"ok": True}
    assert s.calls == 1


def test_retries_server_error_then_succeeds():
    s = _Session(_Resp(503), _Resp(200, {"ok": 1}))
    assert get_json(s, "https://api.test/x") == {"ok": 1}
    assert s.calls == 2


def test_retries_rate_limit_when_retry_after_is_present():
    s = _Session(_Resp(429, headers={"Retry-After": "1"}), _Resp(200, [1, 2]))
    assert get_json(s, "https://api.test/x") == [1, 2]
    assert s.calls == 2


def test_retries_connection_error():
    s = _Session(requests.ConnectionError("réseau coupé"), _Resp(200, {"ok": 1}))
    assert get_json(s, "https://api.test/x") == {"ok": 1}
    assert s.calls == 2


def test_gives_up_after_six_attempts():
    s = _Session(*[_Resp(500) for _ in range(6)])
    with pytest.raises(requests.HTTPError):
        get_json(s, "https://api.test/x")
    assert s.calls == 6


def test_client_error_is_not_retried():
    s = _Session(_Resp(404))
    with pytest.raises(requests.HTTPError):
        get_json(s, "https://api.test/x")
    assert s.calls == 1


def test_exhausted_quota_stops_immediately():
    s = _Session(_Resp(429, headers={"X-RateLimit-Remaining": "0"}))
    with pytest.raises(QuotaExceeded, match="Quota épuisé"):
        get_json(s, "https://api.test/x")
    assert s.calls == 1


@pytest.mark.parametrize(
    "exc, expected",
    [
        (requests.ConnectionError("x"), True),
        (requests.Timeout("x"), True),
        (requests.HTTPError("x", response=_Resp(502)), True),
        (requests.HTTPError("x", response=_Resp(404)), False),
        (requests.HTTPError("x"), False),  # pas de réponse associée
        (QuotaExceeded("x"), False),
        (SchemaDrift("x"), False),
        (ValueError("x"), False),
    ],
)
def test_retryable_classification(exc, expected):
    assert _retryable(exc) is expected
