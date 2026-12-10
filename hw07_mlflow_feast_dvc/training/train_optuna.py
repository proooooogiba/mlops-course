"""Tune CatBoost on Feast features and log a deployable MLflow PyFunc."""

import os
from argparse import ArgumentParser
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

import mlflow
import numpy as np
import optuna
from catboost import CatBoostClassifier
from mlflow.models import infer_signature
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import StratifiedKFold, TimeSeriesSplit

from training.data import FEATURE_COLS, load_data, model_features


MLFLOW_TRACKING_URI = "http://127.0.0.1:5001"
EXPERIMENT_NAME = "olistguard_fraud_hpo"
SEED = 42


def validation_folds(frame, labels, n_splits):
    if "order_timestamp" not in frame:
        return list(StratifiedKFold(n_splits, shuffle=True, random_state=SEED).split(frame, labels))

    # Keep every timestamp on one side of the boundary and validate on
    # unseen dates. Feast only exposes history available before each order.
    days = frame["order_timestamp"].dt.floor("D")
    unique_days = days.drop_duplicates().sort_values().to_numpy()
    return [
        (np.flatnonzero(days.isin(unique_days[train])), np.flatnonzero(days.isin(unique_days[val])))
        for train, val in TimeSeriesSplit(n_splits).split(unique_days)
    ]


def fit_model(X, y, params, iterations):
    n_positive = int(y.sum())
    model = CatBoostClassifier(
        **params, iterations=iterations, loss_function="Logloss",
        scale_pos_weight=(len(y) - n_positive) / n_positive,
        random_seed=SEED, thread_count=2, verbose=False, allow_writing_files=False,
    )
    return model.fit(X, y)


def log_pyfunc_model(model, X):
    example = X.head(5)
    signature = infer_signature(example, model.predict_proba(example)[:, 1])
    with TemporaryDirectory() as tmp:
        model_path = Path(tmp) / "model.cbm"
        model.save_model(str(model_path))
        return mlflow.pyfunc.log_model(
            name="model",
            python_model=str(Path(__file__).with_name("pyfunc_model.py")),
            artifacts={"catboost_model": str(model_path)},
            input_example=example,
            signature=signature,
            pip_requirements=[
                f"{name}=={version(name)}" for name in ("mlflow", "catboost", "numpy", "pandas")
            ],
        )


def run_hpo_study(n_trials=5, *, iterations=None, holdout=None):
    if iterations is None:
        iterations = 20 if os.environ.get("HPO_FAST") == "1" else 300
    if n_trials < 1 or iterations < 1:
        raise ValueError("n_trials and iterations must be positive")
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", MLFLOW_TRACKING_URI))
    mlflow.set_experiment(EXPERIMENT_NAME)

    df = load_data()
    X, y = model_features(df), df["is_fraud"]
    folds = validation_folds(df, y, n_splits=3)
    if not y.isin([0, 1]).all() or any(
        y.iloc[train].nunique() != 2 or y.iloc[val].nunique() != 2 for train, val in folds
    ):
        raise ValueError("Each training and validation fold must contain both binary labels")

    with mlflow.start_run(run_name="optuna_study_master") as parent_run:
        mlflow.log_params({
            "n_trials": n_trials, "iterations": iterations, "n_splits": len(folds),
            "random_seed": SEED, "train_rows": len(X),
        })
        mlflow.set_tag("label_source", "synthetic")

        def objective(trial):
            params = {
                "depth": trial.suggest_int("depth", 4, 8),
                "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.2, log=True),
                "l2_leaf_reg": trial.suggest_float("l2_leaf_reg", 1.0, 10.0),
            }
            with mlflow.start_run(run_name=f"trial_{trial.number}", nested=True):
                mlflow.log_params(params)
                scores = []
                for step, (train, val) in enumerate(folds):
                    model = fit_model(X.iloc[train], y.iloc[train], params, iterations)
                    probabilities = model.predict_proba(X.iloc[val])[:, 1]
                    score = float(average_precision_score(y.iloc[val], probabilities))
                    mlflow.log_metric("fold_pr_auc", score, step=step)
                    scores.append(score)
                mean_score = float(np.mean(scores))
                mlflow.log_metric("val_pr_auc", mean_score)
                return mean_score

        study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=SEED))
        study.optimize(objective, n_trials=n_trials)

        mlflow.log_params({f"best_{name}": value for name, value in study.best_params.items()})
        mlflow.log_metric("best_pr_auc", study.best_value)
        model = fit_model(X, y, study.best_params, iterations)
        if holdout is not None:
            test_y = holdout["is_fraud"]
            probabilities = model.predict_proba(model_features(holdout))[:, 1]
            mlflow.log_param("test_rows", len(holdout))
            mlflow.log_metrics({
                "test_pr_auc": average_precision_score(test_y, probabilities),
                "test_roc_auc": roc_auc_score(test_y, probabilities),
            })
        model_info = log_pyfunc_model(model, X)
        mlflow.set_tag("pyfunc_model_uri", model_info.model_uri)
        print(f"Best validation PR-AUC: {study.best_value:.6f}")
        print(f"PyFunc: {model_info.model_uri}")
        print(f"Run ID: {parent_run.info.run_id}")
        return parent_run.info.run_id


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--iterations", type=int)
    args = parser.parse_args()
    run_hpo_study(args.trials, iterations=args.iterations, holdout=load_data("test"))
