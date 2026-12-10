from datetime import timedelta
from pathlib import Path

from feast import Entity, FeatureView, Field, FileSource, ValueType
from feast.types import Float32, Int64


customer_entity = Entity(
    name="customer_id",
    join_keys=["customer_id"],
    value_type=ValueType.STRING,
    description="Стабильный customer_unique_id покупателя Olist.",
)

customer_stats_source = FileSource(
    name="customer_stats_source",
    path=str(
        Path(__file__).resolve().parents[1] / "dvc_pipeline/data/customer_features.parquet"
    ),
    timestamp_field="event_timestamp",
)

customer_activity_fv = FeatureView(
    name="customer_activity_features",
    entities=[customer_entity],
    ttl=timedelta(days=90),
    schema=[
        Field(name="prior_orders_last_7d", dtype=Int64),
        Field(name="avg_payment_value", dtype=Float32),
        Field(name="max_installments_hist", dtype=Int64),
        Field(name="credit_card_ratio", dtype=Float32),
    ],
    online=True,
    source=customer_stats_source,
    tags={"team": "antifraud", "tier": "tier_1"},
)
