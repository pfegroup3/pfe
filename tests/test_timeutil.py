from datetime import datetime, timedelta, timezone

import pandas as pd

from pfe.common.timeutil import to_utc, to_utc_dt

# Test to_utc (Series)


def test_to_utc_converts_aware_strings_to_utc():
    out = to_utc(pd.Series(["2026-01-05T09:30:00-05:00", "2026-07-06T09:30:00-04:00"]))
    assert str(out.dt.tz) == "UTC"
    assert out.dt.hour.tolist() == [14, 13]


def test_to_utc_naive_with_timezone_handles_dst():
    out = to_utc(pd.Series(["2026-01-05 09:30:00", "2026-07-06 09:30:00"]), naive_tz="America/New_York")
    assert out.dt.hour.tolist() == [14, 13]  # hiver UTC-5, été UTC-4


def test_to_utc_naive_without_timezone_is_taken_as_utc():
    out = to_utc(pd.Series(["2026-01-05 09:30:00"]))
    assert out.iloc[0].hour == 9


def test_to_utc_invalid_value_becomes_nat():
    out = to_utc(pd.Series(["2026-01-05T00:00:00Z", "pas une date"]))
    assert out.isna().tolist() == [False, True]


# Test to_utc_dt (scalaire)


def test_to_utc_dt_naive_is_assumed_utc():
    out = to_utc_dt(datetime(2026, 1, 5, 14, 30))
    assert out.tzinfo is not None and out.utcoffset() == timedelta(0)
    assert out.hour == 14


def test_to_utc_dt_aware_is_converted_to_utc():
    est = timezone(timedelta(hours=-5))
    assert to_utc_dt(datetime(2026, 1, 5, 9, 30, tzinfo=est)).hour == 14


def test_to_utc_dt_none_stays_none():
    assert to_utc_dt(None) is None
