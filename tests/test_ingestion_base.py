import json
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

pytest.importorskip("pyspark")  # base.py importe pyspark.sql.types au chargement

from pfe.common.config import Settings  # noqa: E402
from pfe.common.retry import SchemaDrift  # noqa: E402
from pfe.ingestion import base  # noqa: E402
from pfe.ingestion.base import (  # noqa: E402
    BRONZE_SCHEMA,
    REJECTS_SCHEMA,
    BaseSource,
    Record,
    payload_hash,
    run_source,
    schema_fingerprint,
)

UTC = timezone.utc
WATERMARK = datetime(2026, 1, 5, 14, 0, tzinfo=UTC)
DEFAULT_START = datetime(2026, 1, 1, tzinfo=UTC)


def _ts(minute):
    return datetime(2026, 1, 5, 14, minute, tzinfo=UTC)


def _settings(**overrides):
    values = {
        "catalog": "pfe_test",
        "overlap_minutes": 30,
        "tickers": ("AAPL",),
        "finnhub_key": "",
        "alpaca_key": "",
        "alpaca_secret": "",
        "newsapi_key": "",
        "kafka_password": "",
    }
    values.update(overrides)
    return Settings(**values)


class _Source(BaseSource):
    """Source de test : renvoie les éléments fournis ; 'boom' simule un enregistrement illisible."""

    name = "test_src"
    expected_keys = frozenset({"id"})

    def __init__(self, settings, items):
        super().__init__(settings)
        self.items = items
        self.window = None

    def fetch(self, since, until):
        self.window = (since, until)
        yield from self.items

    def to_record(self, raw):
        if raw.get("boom"):
            raise ValueError("enregistrement illisible")
        return Record(self.name, raw["id"], raw.get("symbol"), raw.get("ts"), None, raw)


class _Frame:
    """Faux DataFrame Spark : garde les lignes, le schéma et la cible de l'écriture."""

    def __init__(self, rows, schema):
        self.rows, self.schema = rows, schema
        self.mode_used = self.table = None
        self.write = self

    def mode(self, mode):
        self.mode_used = mode
        return self

    def saveAsTable(self, name):
        self.table = name


class _Spark:
    def __init__(self):
        self.frames = []

    def createDataFrame(self, rows, schema):
        frame = _Frame(rows, schema)
        self.frames.append(frame)
        return frame


@pytest.fixture
def env(monkeypatch):
    stats = SimpleNamespace(received=0, rejected=0, kept=0, message=None)
    merges, watermarks = [], []

    @contextmanager
    def fake_run_log(spark, catalog, job, source):
        yield stats

    monkeypatch.setattr(base, "run_log", fake_run_log)
    monkeypatch.setattr(base, "get_watermark", lambda spark, catalog, source, default: WATERMARK)
    monkeypatch.setattr(base, "merge_insert_only", lambda *args: merges.append(args))
    monkeypatch.setattr(base, "set_watermark", lambda *args: watermarks.append(args))
    return SimpleNamespace(spark=_Spark(), stats=stats, merges=merges, watermarks=watermarks)


# --------------------------------------------------------------------------- fonctions pures


def test_payload_hash_ignores_key_order_but_not_content():
    a = payload_hash({"x": 1, "y": datetime(2026, 1, 5, tzinfo=UTC)})
    assert a == payload_hash({"y": datetime(2026, 1, 5, tzinfo=UTC), "x": 1})
    assert a != payload_hash({"x": 2, "y": datetime(2026, 1, 5, tzinfo=UTC)})
    assert len(a) == 64


def test_schema_fingerprint_depends_on_keys_only():
    assert schema_fingerprint({"a": 1, "b": 2}) == schema_fingerprint({"b": 9, "a": 8})
    assert schema_fingerprint({"a": 1}) != schema_fingerprint({"a": 1, "b": 2})


def test_bronze_schema_column_order_is_stable():
    assert BRONZE_SCHEMA.fieldNames() == [
        "source",
        "record_id",
        "symbol",
        "published_utc",
        "updated_utc",
        "ingested_utc",
        "payload",
        "record_hash",
        "schema_fp",
    ]
    assert REJECTS_SCHEMA.fieldNames() == ["source", "raw", "error"]


def test_base_source_is_abstract():
    with pytest.raises(TypeError):
        BaseSource(_settings())


# --------------------------------------------------------------------------- run_source


def test_run_source_loads_valid_records_and_advances_watermark(env):
    src = _Source(_settings(), [{"id": "a", "symbol": "AAPL", "ts": _ts(10)}, {"id": "b", "ts": _ts(40)}])
    run_source(env.spark, src, default_start=DEFAULT_START, until=_ts(59))

    assert (env.stats.received, env.stats.kept, env.stats.rejected) == (2, 2, 0)
    assert src.window == (WATERMARK - timedelta(minutes=30), _ts(59))  # watermark - chevauchement

    assert len(env.spark.frames) == 1  # pas de table de rejets
    frame = env.spark.frames[0]
    assert frame.schema is BRONZE_SCHEMA
    first = dict(zip(BRONZE_SCHEMA.fieldNames(), frame.rows[0], strict=True))
    assert (first["source"], first["record_id"], first["symbol"]) == ("test_src", "a", "AAPL")
    assert first["published_utc"] == _ts(10)
    assert json.loads(first["payload"])["id"] == "a"
    assert first["record_hash"] == payload_hash(src.items[0])
    assert first["schema_fp"] == schema_fingerprint(src.items[0])

    ((spark, df, table, keys, name),) = env.merges
    assert df is frame and table == "pfe_test.bronze.raw_events" and name == "test_src"
    assert keys == ["source", "record_id", "record_hash"]
    assert env.watermarks == [(env.spark, "pfe_test", "test_src", _ts(40))]  # plus grande publication


def test_run_source_uses_the_bronze_table_of_the_source(env):
    class _Bars(_Source):
        bronze_table = "bronze.raw_bars"

    run_source(env.spark, _Bars(_settings(), [{"id": "a", "ts": _ts(1)}]), default_start=DEFAULT_START)
    assert env.merges[0][2] == "pfe_test.bronze.raw_bars"


def test_run_source_quarantines_unreadable_and_incomplete_records(env):
    items = [
        {"id": "ok", "ts": _ts(5)},
        {"id": "x", "ts": _ts(6), "boom": True},  # to_record lève une exception
        {"id": "y"},  # pas d'horodatage
    ]
    run_source(env.spark, _Source(_settings(), items), default_start=DEFAULT_START, until=_ts(59))

    assert (env.stats.received, env.stats.kept, env.stats.rejected) == (3, 1, 2)
    good_frame, rejects_frame = env.spark.frames
    assert good_frame.schema is BRONZE_SCHEMA
    assert rejects_frame.schema is REJECTS_SCHEMA
    assert [row[2] for row in rejects_frame.rows] == ["enregistrement illisible", "id/horodatage manquant"]
    assert rejects_frame.mode_used == "append" and rejects_frame.table == "pfe_test.bronze.rejects"


def test_run_source_with_only_rejects_leaves_bronze_and_watermark_untouched(env):
    run_source(env.spark, _Source(_settings(), [{"id": "y"}]), default_start=DEFAULT_START, until=_ts(59))
    assert env.merges == [] and env.watermarks == []
    assert len(env.spark.frames) == 1 and env.spark.frames[0].schema is REJECTS_SCHEMA


def test_run_source_without_records_does_nothing(env):
    run_source(env.spark, _Source(_settings(), []), default_start=DEFAULT_START, until=_ts(59))
    assert env.spark.frames == [] and env.merges == [] and env.watermarks == []
    assert env.stats.received == 0


def test_run_source_stops_on_schema_drift_without_writing(env):
    src = _Source(_settings(), [{"ts": _ts(5)}])  # 'id' manquant
    with pytest.raises(SchemaDrift, match="id"):
        run_source(env.spark, src, default_start=DEFAULT_START, until=_ts(59))
    assert env.merges == [] and env.watermarks == [] and env.spark.frames == []


def test_run_source_reports_heterogeneous_structures(env):
    items = [{"id": "a", "ts": _ts(1)}, {"id": "b", "ts": _ts(2), "extra": 1}]
    run_source(env.spark, _Source(_settings(), items), default_start=DEFAULT_START, until=_ts(59))
    assert env.stats.message.startswith("Hétérogénéité")
    assert "2 empreintes" in env.stats.message


def test_run_source_same_structure_leaves_no_message(env):
    items = [{"id": "a", "ts": _ts(1)}, {"id": "b", "ts": _ts(2)}]
    run_source(env.spark, _Source(_settings(), items), default_start=DEFAULT_START, until=_ts(59))
    assert env.stats.message is None


def test_run_source_defaults_until_to_now(env):
    src = _Source(_settings(), [])
    run_source(env.spark, src, default_start=DEFAULT_START)
    assert abs(datetime.now(UTC) - src.window[1]) < timedelta(seconds=30)


def test_run_source_treats_naive_watermark_as_utc(env, monkeypatch):
    monkeypatch.setattr(
        base, "get_watermark", lambda *args: datetime(2026, 1, 5, 14, 0)
    )  # Spark renvoie du naïf
    src = _Source(_settings(), [])
    run_source(env.spark, src, default_start=DEFAULT_START, until=_ts(59))
    assert src.window[0] == datetime(2026, 1, 5, 13, 30, tzinfo=UTC)
