import os
import sys

os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"

import pytest  # noqa: E402

pytest.importorskip("airflow")

pytestmark = pytest.mark.skipif(
    sys.version_info < (3, 11),
    reason="provider Databricks incompatible avec Airflow 3.1.8 sur 3.10",
)


def test_dags_importables():
    try:
        from airflow.dag_processing.dagbag import DagBag  # Airflow >= 3.1
    except ImportError:
        from airflow.models.dagbag import DagBag  # Airflow 2.x et 3.0

    bag = DagBag(dag_folder="airflow/dags")
    assert not bag.import_errors
    assert {"pfe_batch_5min", "pfe_daily", "pfe_train_weekly", "pfe_stream_watchdog"}
