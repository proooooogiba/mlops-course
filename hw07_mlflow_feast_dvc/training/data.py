"""The shared feature contract for offline training and online scoring."""

from pathlib import Path

import pandas as pd
from feast import FeatureStore

from feature_store.features import customer_activity_fv


PROJECT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_DIR / "dvc_pipeline" / "data"
FEAST_REPO = PROJECT_DIR / "feature_store"
ORDER_COLS = [
    "total_items_count", "total_products_price", "total_freight_value", "freight_ratio",
    "total_payment_value", "max_installments", "payment_sequential_count",
    "has_credit_card", "has_voucher", "has_boleto", "order_hour", "order_dayofweek",
]
HISTORY_COLS = [field.name for field in customer_activity_fv.schema]
FEATURE_COLS = ORDER_COLS + HISTORY_COLS
FEATURE_REFS = [f"{customer_activity_fv.name}:{name}" for name in HISTORY_COLS]


def read_split(split):
    return pd.read_parquet(DATA_DIR / f"{split}_fraud.parquet")


def load_data(split="train"):
    orders = read_split(split)
    store = FeatureStore(repo_path=str(FEAST_REPO))
    history = store.get_historical_features(
        entity_df=orders[["order_id", "customer_id", "event_timestamp"]],
        features=FEATURE_REFS,
    ).to_df()
    # Preserve orders for which the file store returns no historical match.
    frame = orders.merge(history[["order_id", *HISTORY_COLS]], on="order_id",
                         how="left", validate="one_to_one")
    return frame.sort_values(["order_timestamp", "order_id"]).reset_index(drop=True)


def model_features(frame):
    features = frame[FEATURE_COLS].astype("float64")
    features[HISTORY_COLS] = features[HISTORY_COLS].fillna(0.0)
    return features


def online_features(store, orders):
    result = store.get_online_features(
        features=FEATURE_REFS,
        entity_rows=orders[["customer_id"]].to_dict("records"),
    ).to_df()
    joined = orders[ORDER_COLS].reset_index(drop=True).join(result[HISTORY_COLS])
    return model_features(joined)
