from datetime import datetime, timedelta, timezone

from pfe.common.timeutil import to_utc_dt


def test_naive_is_assumed_utc():
    out = to_utc_dt(datetime(2026, 1, 5, 14, 30))
    assert out.tzinfo is not None and out.utcoffset() == timedelta(0)
    assert out.hour == 14


def test_aware_is_converted_to_utc():
    est = timezone(timedelta(hours=-5))
    assert to_utc_dt(datetime(2026, 1, 5, 9, 30, tzinfo=est)).hour == 14


def test_none_stays_none():
    assert to_utc_dt(None) is None