"""Self-contained MLflow model that scores a prepared feature frame."""

import mlflow
from catboost import CatBoostClassifier


class FraudPyFuncModel(mlflow.pyfunc.PythonModel):
    def load_context(self, context):
        self.model = CatBoostClassifier()
        self.model.load_model(context.artifacts["catboost_model"])

    def predict(self, context, model_input, params=None):
        return self.model.predict_proba(model_input)[:, 1]


mlflow.models.set_model(FraudPyFuncModel())
