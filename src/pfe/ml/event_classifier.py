"""
Modèle 2b : classification de l'ampleur (faible/moyenne/forte) — validation chronologique + baseline.
Inclut une ablation par groupes de features, une matrice de confusion et une variante dédupliquée
(un événement par titre et par créneau de temps).
"""

from __future__ import annotations

import decimal

import numpy as np
import pandas as pd

NAMES = ["faible", "moyenne", "forte"]

# Groupes de features : (catégorielles, numériques)
GROUPS: dict[str, tuple[list[str], list[str]]] = {
    "session": (["session_type", "hour_bucket"], []),
    "meta": (["source", "category"], ["cluster_size", "n_tickers"]),
    "vol": ([], ["log_vol_15m", "log_vol_1d"]),
    "sentiment": (["sentiment_label"], ["sentiment_score"]),
}
ALL_GROUPS = ["session", "meta", "vol", "sentiment"]
ABLATIONS: list[tuple[str, list[str]]] = [
    ("session", ["session"]),
    ("session+meta", ["session", "meta"]),
    ("session+meta+vol", ["session", "meta", "vol"]),
    ("session+meta+sentiment", ["session", "meta", "sentiment"]),
    ("complet", ALL_GROUPS),
    ("vol_seul", ["vol"]),
    ("sentiment_seul", ["sentiment"]),
]


def _decimals_to_float(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for c in df.columns:
        if df[c].dtype == object:
            vals = df[c].dropna()
            if len(vals) and vals.map(lambda v: isinstance(v, decimal.Decimal)).all():
                df[c] = df[c].astype(float)
    return df


def make_target(abs_car: pd.Series, train_mask: pd.Series) -> pd.Series:
    """Terciles calculés sur le TRAIN seulement (pas de fuite de distribution)."""
    q1, q2 = abs_car[train_mask].quantile([1 / 3, 2 / 3])
    return pd.Series(
        np.select([abs_car <= q1, abs_car <= q2], [0, 1], 2), index=abs_car.index, name="magnitude"
    )


def prepare(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    ts = pd.to_datetime(d["published_utc"], utc=True)
    d["hour_bucket"] = ts.dt.tz_convert("America/New_York").dt.hour.astype(str)
    for src, dst in (("pre_vol_15m", "log_vol_15m"), ("pre_vol_1d", "log_vol_1d")):
        if src in d.columns:
            d[dst] = np.log(pd.to_numeric(d[src], errors="coerce").clip(lower=1e-6))
    for c in ("sentiment_score", "cluster_size", "n_tickers"):
        d[c] = pd.to_numeric(d[c], errors="coerce").astype(float)
    d["sentiment_score"] = d["sentiment_score"].fillna(0.0)
    return d


def _features(d: pd.DataFrame, groups: list[str]) -> tuple[list[str], list[str]]:
    """Colonnes présentes ET non constantes (une colonne constante n'apporte rien)."""

    def ok(c: str) -> bool:
        return c in d.columns and d[c].nunique(dropna=True) > 1

    cat = [c for g in groups for c in GROUPS[g][0] if ok(c)]
    num = [c for g in groups for c in GROUPS[g][1] if ok(c)]
    return cat, num


def build_models(cat: list[str], num: list[str], seed: int = 42, n_trees: int = 400):
    from sklearn.compose import ColumnTransformer
    from sklearn.dummy import DummyClassifier
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler
    from xgboost import XGBClassifier

    parts = []
    if cat:
        parts.append(("c", OneHotEncoder(handle_unknown="ignore", min_frequency=10), cat))
    if num:
        parts.append(("n", StandardScaler(), num))
    prep = ColumnTransformer(parts)
    return {
        "baseline_prior": DummyClassifier(strategy="prior"),
        "baseline_logreg": Pipeline(
            [("p", prep), ("m", LogisticRegression(max_iter=1000, class_weight="balanced"))]
        ),
        "xgboost": Pipeline(
            [
                ("p", prep),
                (
                    "m",
                    XGBClassifier(
                        n_estimators=n_trees,
                        max_depth=5,
                        learning_rate=0.05,
                        subsample=0.8,
                        colsample_bytree=0.8,
                        objective="multi:softprob",
                        eval_metric="mlogloss",
                        tree_method="hist",
                        random_state=seed,
                        n_jobs=-1,
                    ),
                ),
            ]
        ),
        "random_forest": Pipeline(
            [
                ("p", prep),
                (
                    "m",
                    RandomForestClassifier(
                        n_estimators=n_trees,
                        min_samples_leaf=5,
                        class_weight="balanced_subsample",
                        n_jobs=-1,
                        random_state=seed,
                    ),
                ),
            ]
        ),
    }


def _evaluate(model, tr: pd.DataFrame, te: pd.DataFrame, X_cols: list[str], n_splits: int):
    """Renvoie (métriques, prédictions du hold-out)."""
    from sklearn.metrics import balanced_accuracy_score, f1_score, log_loss
    from sklearn.model_selection import TimeSeriesSplit

    cv = []
    for a, b in TimeSeriesSplit(n_splits=n_splits, gap=50).split(tr):
        y_a = tr.iloc[a]["magnitude"]
        if y_a.nunique() < 2:  # pli sans deux classes : ignoré
            continue
        model.fit(tr.iloc[a][X_cols], y_a)
        cv.append(f1_score(tr.iloc[b]["magnitude"], model.predict(tr.iloc[b][X_cols]), average="macro"))
    model.fit(tr[X_cols], tr["magnitude"])
    proba, pred = model.predict_proba(te[X_cols]), model.predict(te[X_cols])
    m = {
        "cv_macro_f1_mean": float(np.mean(cv)) if cv else float("nan"),
        "cv_macro_f1_std": float(np.std(cv)) if cv else float("nan"),
        "holdout_macro_f1": float(f1_score(te["magnitude"], pred, average="macro")),
        "holdout_bal_acc": float(balanced_accuracy_score(te["magnitude"], pred)),
        "holdout_logloss": float(log_loss(te["magnitude"], proba, labels=[0, 1, 2])),
    }
    return m, pred


def _log_confusion(y_true, y_pred, prefix: str = "") -> None:
    import mlflow
    from sklearn.metrics import classification_report, confusion_matrix

    labels = [0, 1, 2]
    cm = confusion_matrix(y_true, y_pred, labels=labels)
    cmn = confusion_matrix(y_true, y_pred, labels=labels, normalize="true")
    mlflow.log_dict(
        {"classes": NAMES, "effectifs": cm.tolist(), "normalise_par_ligne": cmn.round(3).tolist()},
        f"{prefix}confusion_matrix.json",
    )
    rep = classification_report(
        y_true, y_pred, labels=labels, target_names=NAMES, output_dict=True, zero_division=0
    )
    mlflow.log_dict(rep, f"{prefix}classification_report.json")
    for i, n in enumerate(NAMES):
        mlflow.log_metric(f"holdout_recall_{n}", float(cmn[i, i]))
        mlflow.log_metric(f"holdout_precision_{n}", float(rep[n]["precision"]))
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt

        fig, ax = plt.subplots(figsize=(4.8, 4.2))
        im = ax.imshow(cmn, vmin=0, vmax=1, cmap="Blues")
        ax.set_xticks(range(3))
        ax.set_xticklabels(NAMES)
        ax.set_yticks(range(3))
        ax.set_yticklabels(NAMES)
        ax.set_xlabel("Classe prédite")
        ax.set_ylabel("Classe réelle")
        for i in range(3):
            for j in range(3):
                ax.text(
                    j,
                    i,
                    f"{cm[i, j]}\n({cmn[i, j]:.0%})",
                    ha="center",
                    va="center",
                    color="white" if cmn[i, j] > 0.5 else "black",
                )
        fig.colorbar(im)
        fig.tight_layout()
        mlflow.log_figure(fig, f"{prefix}confusion_matrix.png")
        plt.close(fig)
    except Exception:  # noqa: S110  le graphique est facultatif : le JSON suffit
        pass


def train_and_log(
    df: pd.DataFrame,
    experiment: str,
    registered_name: str,
    n_splits: int = 5,
    holdout: float = 0.2,
    ablation: bool = True,
    dedupe_window_min: int | None = None,
    target="abs_car",
) -> dict:
    """df : une ligne par (article first, ticker) avec abs_car, features, published_utc, hk_security.

    Validation : TimeSeriesSplit avec `gap` + hold-out final chronologique.
    dedupe_window_min : si fourni, garde un seul événement par (titre, créneau de N minutes).
    """
    import mlflow

    d = prepare(_decimals_to_float(df).sort_values("published_utc").reset_index(drop=True))

    if dedupe_window_min:
        secs = (
            pd.to_datetime(d["published_utc"], utc=True) - pd.Timestamp("1970-01-01", tz="UTC")
        ).dt.total_seconds()
        d["_b"] = (secs // (dedupe_window_min * 60)).astype("int64")
        d = d.drop_duplicates(["hk_security", "_b"]).drop(columns="_b").reset_index(drop=True)
        if len(d) < 300:
            raise RuntimeError(f"Jeu dédupliqué trop petit : {len(d)} lignes (minimum 300).")

    if target == "abs_car_std":
        d = d[d["pre_vol_1d"].notna() & (d["pre_vol_1d"] > 0)].copy()
        d["abs_car_std"] = d["abs_car"] / (d["pre_vol_1d"] * np.sqrt(76))
        d = d.reset_index(drop=True)

    cut = int(len(d) * (1 - holdout))
    tr_mask = pd.Series(np.arange(len(d)) < cut, index=d.index)

    vol_cols = [c for c in ("log_vol_15m", "log_vol_1d") if c in d.columns]
    if vol_cols:  # imputation par la médiane du TRAIN
        d[vol_cols] = d[vol_cols].fillna(d.loc[tr_mask, vol_cols].median())

    d["magnitude"] = make_target(d[target], tr_mask)
    tr, te = d[tr_mask], d[~tr_mask]
    tag = (f"dedup{dedupe_window_min}|" if dedupe_window_min else "") + (
        f"{target}|" if target != "abs_car" else ""
    )

    mlflow.set_experiment(experiment)
    cat, num = _features(d, ALL_GROUPS)
    X_cols = cat + num

    results: dict = {}
    for name, model in build_models(cat, num).items():
        with mlflow.start_run(run_name=f"{tag}{name}") as run:
            m, pred = _evaluate(model, tr, te, X_cols, n_splits)
            mlflow.log_params(
                {
                    "model": name,
                    "n_train": len(tr),
                    "n_test": len(te),
                    "dedupe_window_min": dedupe_window_min or 0,
                    "features": ",".join(X_cols),
                }
            )
            mlflow.log_metrics(m)
            _log_confusion(te["magnitude"], pred)
            mlflow.sklearn.log_model(
                model,
                "model",
                input_example=te[X_cols].head(3),
                registered_model_name=f"{registered_name}_{name}",
            )
            results[name] = {"run_id": run.info.run_id, **m}

    if ablation:
        results["ablation"] = {}
        for label, groups in ABLATIONS:
            a_cat, a_num = _features(d, groups)
            if not (a_cat or a_num):
                continue
            for mname in ("baseline_logreg", "random_forest"):
                model = build_models(a_cat, a_num, n_trees=200)[mname]
                with mlflow.start_run(run_name=f"{tag}ablation|{label}|{mname}"):
                    m, _ = _evaluate(model, tr, te, a_cat + a_num, n_splits)
                    mlflow.log_params(
                        {"ablation": label, "model": mname, "features": ",".join(a_cat + a_num)}
                    )
                    mlflow.log_metrics(m)
                    results["ablation"][f"{label}|{mname}"] = m
    return results
