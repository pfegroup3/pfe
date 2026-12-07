"""
Modèle 2c : direction de la réaction (CAR > 0) — test de la valeur prédictive du sentiment.
Le sentiment renseigne sur le SENS d'une réaction, pas sur son ampleur : c'est le test pertinent de FinBERT.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from pfe.ml.event_classifier import ALL_GROUPS, _decimals_to_float, _features, prepare

VARIANTES: list[tuple[str, list[str]]] = [
    ("sentiment_seul", ["sentiment"]),
    ("sans_sentiment", ["session", "meta", "vol"]),
    ("complet", ALL_GROUPS),
]


def _build(kind: str, cat: list[str], num: list[str], seed: int = 42):
    from sklearn.compose import ColumnTransformer
    from sklearn.dummy import DummyClassifier
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    if kind == "prior":
        return DummyClassifier(strategy="prior")
    parts = []
    if cat:
        parts.append(("c", OneHotEncoder(handle_unknown="ignore", min_frequency=10), cat))
    if num:
        parts.append(("n", StandardScaler(), num))
    clf = (
        LogisticRegression(max_iter=1000, class_weight="balanced")
        if kind == "logreg"
        else RandomForestClassifier(
            n_estimators=300,
            min_samples_leaf=10,
            class_weight="balanced_subsample",
            n_jobs=-1,
            random_state=seed,
        )
    )
    return Pipeline([("p", ColumnTransformer(parts)), ("m", clf)])


def _auc(y, p) -> float:
    from sklearn.metrics import roc_auc_score

    return float(roc_auc_score(y, p)) if len(set(y)) > 1 else float("nan")


def _evaluate(model, tr: pd.DataFrame, te: pd.DataFrame, X_cols: list[str], n_splits: int) -> dict:
    from sklearn.metrics import accuracy_score, balanced_accuracy_score, log_loss
    from sklearn.model_selection import TimeSeriesSplit

    cv = []
    for a, b in TimeSeriesSplit(n_splits=n_splits, gap=50).split(tr):
        y_a = tr.iloc[a]["up"]
        if y_a.nunique() < 2:
            continue
        model.fit(tr.iloc[a][X_cols], y_a)
        cv.append(_auc(tr.iloc[b]["up"], model.predict_proba(tr.iloc[b][X_cols])[:, 1]))
    model.fit(tr[X_cols], tr["up"])
    proba = model.predict_proba(te[X_cols])[:, 1]
    pred = (proba >= 0.5).astype(int)
    return {
        "cv_auc_mean": float(np.nanmean(cv)) if cv else float("nan"),
        "cv_auc_std": float(np.nanstd(cv)) if cv else float("nan"),
        "holdout_auc": _auc(te["up"], proba),
        "holdout_acc": float(accuracy_score(te["up"], pred)),
        "holdout_bal_acc": float(balanced_accuracy_score(te["up"], pred)),
        "holdout_logloss": float(log_loss(te["up"], np.clip(proba, 1e-6, 1 - 1e-6), labels=[0, 1])),
    }


def train_direction(
    df: pd.DataFrame, experiment: str, n_splits: int = 5, holdout: float = 0.2, significant_only: bool = False
) -> dict:
    """Classe 1 = CAR > 0. significant_only : ne garde que les événements avec p_value < 0,05."""
    import mlflow
    from scipy.stats import spearmanr

    d = prepare(_decimals_to_float(df).sort_values("published_utc").reset_index(drop=True))
    if significant_only and "p_value" in d.columns:
        d = d[d["p_value"] < 0.05].reset_index(drop=True)
    if len(d) < 300:
        raise RuntimeError(f"Jeu trop petit pour le modèle de direction : {len(d)} lignes (minimum 300).")

    d["up"] = (d["car"] > 0).astype(int)
    cut = int(len(d) * (1 - holdout))
    tr_mask = pd.Series(np.arange(len(d)) < cut, index=d.index)
    vol_cols = [c for c in ("log_vol_15m", "log_vol_1d") if c in d.columns]
    if vol_cols:
        d[vol_cols] = d[vol_cols].fillna(d.loc[tr_mask, vol_cols].median())
    tr, te = d[tr_mask], d[~tr_mask]
    tag = "dir|sig|" if significant_only else "dir|"

    # Diagnostic direct : corrélation de rang entre le score de sentiment et le CAR signé (hold-out)
    rho, rho_p = spearmanr(te["sentiment_score"], te["car"])

    mlflow.set_experiment(experiment)
    full_cat, full_num = _features(d, ALL_GROUPS)
    results: dict = {
        "n": len(d),
        "part_hausse_train": float(tr["up"].mean()),
        "spearman_sentiment_car": float(rho),
        "spearman_p": float(rho_p),
    }

    runs = [("prior", "prior", ALL_GROUPS)] + [
        (lab, k, g) for lab, g in VARIANTES for k in ("logreg", "random_forest")
    ]
    for label, kind, groups in runs:
        cat, num = _features(d, groups)
        X_cols = full_cat + full_num if kind == "prior" else cat + num
        if not X_cols:
            continue
        model = _build(kind, *(([], []) if kind == "prior" else (cat, num)))
        with mlflow.start_run(run_name=f"{tag}{label}|{kind}"):
            m = _evaluate(model, tr, te, X_cols, n_splits)
            mlflow.log_params(
                {
                    "task": "direction",
                    "variante": label,
                    "model": kind,
                    "n": len(d),
                    "significant_only": significant_only,
                    "features": ",".join(X_cols),
                }
            )
            mlflow.log_metrics({**m, "spearman_sentiment_car": float(rho), "spearman_p": float(rho_p)})
            results[f"{label}|{kind}"] = m
    return results
