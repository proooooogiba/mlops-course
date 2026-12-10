"""Build temporal order splits and Feast snapshots from the Olist release."""

from argparse import ArgumentParser
from pathlib import Path
from zipfile import ZipFile

import numpy as np
import pandas as pd
import yaml


def read_table(archive, name, columns):
    with archive.open(f"olist_{name}_dataset.csv") as csv:
        return pd.read_csv(csv, usecols=columns)


def load_orders(path):
    with ZipFile(path) as archive:
        orders = read_table(
            archive, "orders", ["order_id", "customer_id", "order_purchase_timestamp"]
        )
        customers = read_table(archive, "customers", ["customer_id", "customer_unique_id"])
        items = read_table(archive, "order_items", ["order_id", "price", "freight_value"])
        payments = read_table(
            archive, "order_payments",
            ["order_id", "payment_type", "payment_value", "payment_installments"],
        )

    item_features = items.groupby("order_id").agg(
        total_items_count=("price", "size"),
        total_products_price=("price", "sum"),
        total_freight_value=("freight_value", "sum"),
    )
    for payment_type in ("credit_card", "voucher", "boleto"):
        payments[f"has_{payment_type}"] = payments["payment_type"].eq(payment_type)
    payment_features = payments.groupby("order_id").agg(
        total_payment_value=("payment_value", "sum"),
        max_installments=("payment_installments", "max"),
        payment_sequential_count=("payment_value", "size"),
        has_credit_card=("has_credit_card", "max"),
        has_voucher=("has_voucher", "max"),
        has_boleto=("has_boleto", "max"),
    )

    orders = orders.merge(customers, on="customer_id", validate="many_to_one")
    orders["customer_id"] = orders.pop("customer_unique_id")
    orders = orders.join(item_features, on="order_id", how="inner", validate="one_to_one")
    orders = orders.join(payment_features, on="order_id", how="inner", validate="one_to_one")
    # Olist timestamps omit an offset; interpret the recorded clock consistently.
    orders["order_timestamp"] = pd.to_datetime(orders.pop("order_purchase_timestamp"), utc=True)
    orders["freight_ratio"] = orders["total_freight_value"].div(
        orders["total_freight_value"] + orders["total_products_price"]
    ).fillna(0.0)
    orders["order_hour"] = orders["order_timestamp"].dt.hour
    orders["order_dayofweek"] = orders["order_timestamp"].dt.dayofweek
    return orders.sort_values(["order_timestamp", "order_id"]).reset_index(drop=True)


def customer_snapshots(orders):
    # The seven-day count changes both on arrival and on expiry of an order.
    # Group simultaneous arrivals before updating the history at their timestamp.
    arrivals = orders.groupby(["customer_id", "order_timestamp"], as_index=False).agg(
        orders=("order_id", "size"),
        payment=("total_payment_value", "sum"),
        installments=("max_installments", "max"),
        credit_card_orders=("has_credit_card", "sum"),
    ).rename(columns={"order_timestamp": "event_timestamp"})
    expiries = arrivals[["customer_id", "event_timestamp", "orders"]].copy()
    expiries["event_timestamp"] += pd.Timedelta(days=7)
    expiries["count_change"] = -expiries.pop("orders")
    events = pd.concat([arrivals.assign(count_change=arrivals["orders"]), expiries])
    events = events.groupby(["customer_id", "event_timestamp"], as_index=False).agg(
        orders=("orders", "sum"),
        payment=("payment", "sum"),
        installments=("installments", "max"),
        credit_card_orders=("credit_card_orders", "sum"),
        count_change=("count_change", "sum"),
    )
    events["installments"] = events["installments"].fillna(0)
    by_customer = events.groupby("customer_id", sort=False)
    orders_seen = by_customer["orders"].cumsum()
    events["prior_orders_last_7d"] = by_customer["count_change"].cumsum().astype("int64")
    events["avg_payment_value"] = (by_customer["payment"].cumsum() / orders_seen).astype("float32")
    events["max_installments_hist"] = by_customer["installments"].cummax().astype("int64")
    events["credit_card_ratio"] = (
        by_customer["credit_card_orders"].cumsum() / orders_seen
    ).astype("float32")
    return events[[
        "customer_id", "event_timestamp", "prior_orders_last_7d", "avg_payment_value",
        "max_installments_hist", "credit_card_ratio",
    ]]


def prepare(source, output_dir, seed, cutoff):
    orders = load_orders(source)
    # The public Olist data has no fraud labels; sample a reproducible teaching
    # target with a signal in the order features and independent label noise.
    log_odds = (
        -4.5 + 0.35 * np.log1p(orders["total_payment_value"])
        + 0.17 * orders["max_installments"]
        + 1.5 * orders["freight_ratio"] - 0.5 * orders["has_credit_card"].astype(float)
    )
    probability = 1 / (1 + np.exp(-log_odds))
    orders["is_fraud"] = np.random.default_rng(seed).binomial(1, probability)
    # Feast includes events at the lookup timestamp. Move the lookup back one
    # microsecond to exclude the current order and any simultaneous arrivals.
    orders["event_timestamp"] = orders["order_timestamp"] - pd.Timedelta(microseconds=1)
    before_cutoff = orders["order_timestamp"] < pd.Timestamp(cutoff, tz="UTC")
    splits = {"train": orders[before_cutoff], "test": orders[~before_cutoff]}
    if any(split["is_fraud"].nunique() != 2 for split in splits.values()):
        raise ValueError("Both temporal splits must contain both classes; check test_cutoff_date")

    output_dir.mkdir(parents=True, exist_ok=True)
    for name, split in splits.items():
        split.to_parquet(output_dir / f"{name}_fraud.parquet", index=False)
        print(f"{name}: {len(split)} orders, synthetic positives={split['is_fraud'].sum()}")
    snapshots = customer_snapshots(orders)
    snapshots.to_parquet(output_dir / "customer_features.parquet", index=False)
    print(f"Feast source: {len(snapshots)} snapshots")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/raw/olist-v2.zip"))
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--params", type=Path, default=Path("params.yaml"))
    args = parser.parse_args()
    split = yaml.safe_load(args.params.read_text())["split"]
    prepare(args.input, args.output_dir, split["random_seed"], split["test_cutoff_date"])
