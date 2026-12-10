"""Replay a held-out order through Feast online and the registered Champion."""

import json
import os
from argparse import ArgumentParser

import mlflow
from feast import FeatureStore

from training.data import FEAST_REPO, online_features, read_split
from training.promote_model import ALIAS, REGISTERED_MODEL_NAME
from training.train_optuna import MLFLOW_TRACKING_URI


def score_order(order):
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", MLFLOW_TRACKING_URI))
    feature_frame = online_features(FeatureStore(repo_path=str(FEAST_REPO)), order)
    model = mlflow.pyfunc.load_model(f"models:/{REGISTERED_MODEL_NAME}@{ALIAS}")
    return float(model.predict(feature_frame)[0])


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("order_id")
    parser.add_argument("--show-cutoff", action="store_true")
    args = parser.parse_args()
    orders = read_split("test")
    order = orders.loc[orders["order_id"] == args.order_id]
    if order.empty:
        parser.error(f"Unknown test order: {args.order_id}")
    if args.show_cutoff:
        print(order["event_timestamp"].iat[0].isoformat())
    else:
        print(json.dumps({"order_id": args.order_id, "fraud_probability": score_order(order)}))
