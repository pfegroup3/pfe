import importlib
import os
import sys
from unittest.mock import MagicMock

import pytest

import pfe


@pytest.fixture
def cli(monkeypatch):
    """Charge pfe.cli avec un faux module jobs : aucun job Spark n'est lancé."""
    fake_jobs = MagicMock()
    monkeypatch.setitem(sys.modules, "pfe.jobs", fake_jobs)
    monkeypatch.setattr(pfe, "jobs", fake_jobs, raising=False)
    monkeypatch.delitem(sys.modules, "pfe.cli", raising=False)
    # main() modifie ces variables : monkeypatch les restaure en fin de test
    monkeypatch.setenv("PFE_CATALOG", "initial")
    monkeypatch.setenv("TICKERS", "initial")
    module = importlib.import_module("pfe.cli")
    yield module, fake_jobs
    sys.modules.pop("pfe.cli", None)


def _run(module, monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["pfe", *args])
    module.main()


def test_ingest_dispatch_and_environment(cli, monkeypatch):
    module, jobs = cli
    _run(
        module, monkeypatch,
        "--catalog", "pfe_x", "--tickers", "AAPL,MSFT",
        "ingest", "--source", "finnhub_news", "--lookback-days", "5",
    )  # fmt: skip
    jobs.ingest.assert_called_once_with("finnhub_news", 5)
    assert os.environ["PFE_CATALOG"] == "pfe_x"
    assert os.environ["TICKERS"] == "AAPL,MSFT"


def test_ingest_default_lookback_is_three_days(cli, monkeypatch):
    module, jobs = cli
    _run(module, monkeypatch, "ingest", "--source", "alpaca_bars_1m")
    jobs.ingest.assert_called_once_with("alpaca_bars_1m", 3)


def test_options_absent_leave_environment_untouched(cli, monkeypatch):
    module, jobs = cli
    _run(module, monkeypatch, "ingest", "--source", "sec_8k")
    assert os.environ["PFE_CATALOG"] == "initial"
    assert os.environ["TICKERS"] == "initial"


def test_enrich_default_and_custom_lookback(cli, monkeypatch):
    module, jobs = cli
    _run(module, monkeypatch, "enrich")
    jobs.enrich.assert_called_once_with(72)
    jobs.enrich.reset_mock()
    _run(module, monkeypatch, "enrich", "--lookback-hours", "24")
    jobs.enrich.assert_called_once_with(24)


@pytest.mark.parametrize("command", ["train", "health", "compute_car"])
def test_simple_commands_call_the_matching_job(cli, monkeypatch, command):
    module, jobs = cli
    _run(module, monkeypatch, command)
    getattr(jobs, command).assert_called_once_with()


def test_missing_command_is_rejected(cli, monkeypatch):
    module, _ = cli
    with pytest.raises(SystemExit) as exc:
        _run(module, monkeypatch)
    assert exc.value.code == 2


def test_ingest_requires_a_source(cli, monkeypatch):
    module, _ = cli
    with pytest.raises(SystemExit) as exc:
        _run(module, monkeypatch, "ingest")
    assert exc.value.code == 2
