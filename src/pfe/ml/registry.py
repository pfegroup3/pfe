"""Cycle de vie des modèles : challenger -> champion (alias MLflow) avec marge minimale."""

from __future__ import annotations


def promote_if_better(
    name: str, challenger_version: str, metric: str = "holdout_macro_f1", margin: float = 0.01
) -> bool:
    from mlflow.tracking import MlflowClient

    c = MlflowClient()
    c.set_registered_model_alias(name, "challenger", challenger_version)
    mv = c.get_model_version(name, challenger_version)
    if mv.run_id is None:
        raise ValueError(f"Aucun run associé à {name} v{challenger_version}")
    new = c.get_run(mv.run_id).data.metrics[metric]
    try:
        champ = c.get_model_version_by_alias(name, "champion")
        if champ.run_id is None:
            raise ValueError("modèle champion sans run associé")  # traité par le except ci-dessous
        old = c.get_run(champ.run_id).data.metrics[metric]
    except Exception:
        old = float("-inf")
    if new >= old + margin:
        c.set_registered_model_alias(name, "champion", challenger_version)
        return True
    return False
