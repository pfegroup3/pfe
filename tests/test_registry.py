from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("mlflow")

from pfe.ml.registry import promote_if_better


def _client(new, champ):
    c = MagicMock()
    c.get_model_version.return_value.run_id = "run_new"
    metrics = {"run_new": new, "run_old": champ}

    def get_run(rid):
        r = MagicMock()
        r.data.metrics = {"holdout_macro_f1": metrics[rid]}
        return r

    c.get_run.side_effect = get_run
    if champ is None:
        c.get_model_version_by_alias.side_effect = Exception("pas de champion")
    else:
        c.get_model_version_by_alias.return_value.run_id = "run_old"
    return c


def test_promotes_when_better_than_champion():
    c = _client(0.50, 0.40)
    with patch("mlflow.tracking.MlflowClient", return_value=c):
        assert promote_if_better("m", "3") is True
    c.set_registered_model_alias.assert_called_with("m", "champion", "3")


def test_not_promoted_when_not_better():
    with patch("mlflow.tracking.MlflowClient", return_value=_client(0.40, 0.40)):
        assert promote_if_better("m", "3") is False


def test_promotes_when_no_champion():
    with patch("mlflow.tracking.MlflowClient", return_value=_client(0.30, None)):
        assert promote_if_better("m", "1") is True
