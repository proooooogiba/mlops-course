"""Register the PyFunc from a completed training run and assign Champion."""

import os
from argparse import ArgumentParser

import mlflow
from mlflow.tracking import MlflowClient

from training.train_optuna import MLFLOW_TRACKING_URI


REGISTERED_MODEL_NAME = "OlistGuard_FraudClassifier"
ALIAS = "Champion"


def promote_to_champion(run_id):
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", MLFLOW_TRACKING_URI))
    client = MlflowClient()
    run = client.get_run(run_id)
    model_uri = run.data.tags.get("pyfunc_model_uri")
    if run.info.status != "FINISHED" or not model_uri:
        raise ValueError(f"Run {run_id} must be finished and contain a logged PyFunc")

    candidates = client.search_model_versions(
        f"name = '{REGISTERED_MODEL_NAME}' AND run_id = '{run.info.run_id}'"
    )
    ready = [model for model in candidates if model.status == "READY"]
    model = max(ready, key=lambda item: int(item.version)) if ready else mlflow.register_model(
        model_uri, REGISTERED_MODEL_NAME,
    )
    client.set_registered_model_alias(REGISTERED_MODEL_NAME, ALIAS, model.version)
    print(f"models:/{REGISTERED_MODEL_NAME}@{ALIAS} → version {model.version}")
    return model


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    promote_to_champion(parser.parse_args().run_id)
