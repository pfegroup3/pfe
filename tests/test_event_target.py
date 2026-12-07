import numpy as np
import pandas as pd
import pytest

pytest.importorskip("sklearn")
pytest.importorskip("mlflow")

from pfe.ml.event_classifier import make_target


def test_terciles_computed_on_train_only():
    abs_car = pd.Series(np.arange(9, dtype=float))
    train = pd.Series([True] * 6 + [False] * 3)
    y = make_target(abs_car, train)
    assert set(y.unique()) <= {0, 1, 2}
    assert y.name == "magnitude"
    assert (y.index == abs_car.index).all()
    assert y.iloc[7] == 2  # les valeurs grandes du test tombent dans la classe « forte »
