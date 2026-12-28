"""Stream simulated orders and stock changes to Confluent Cloud.

Starts from inventory.csv on every run. Stop with Ctrl+C.
Use --dry-run to print events without connecting.
"""
import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

BASE = Path(__file__).resolve().parent


def stock_status(stock, reorder_point):
    if stock == 0:
        return "OUT_OF_STOCK"
    return "LOW" if stock <= reorder_point else "OK"


class Store:
    """Keeps current stock in memory and turns activity into events."""

    def __init__(self, config):
        cfg = config["kafka"]
        data_dir = BASE / config["data_dir"]
        self.cfg = cfg
        self.rows = pd.read_csv(BASE / cfg["inventory_file"]).to_dict("records")
        self.weights = [r["units_sold"] + 1 for r in self.rows]

        stores = pd.read_csv(
            data_dir / config["inventory"]["stores_file"],
            usecols=["store_id", "store_country"],
        )
        country = dict(zip(stores["store_id"], stores["store_country"]))
        for row in self.rows:
            row["store_country"] = country[row["store_id"]]
            row["stocked_on"] = row["snapshot_date"]  # live stock starts at the snapshot, not in 1998

        customers = pd.read_csv(
            data_dir / cfg["customers_file"],
            usecols=["customer_id", "customer_country"],
        )
        self.customers = {
            country: group["customer_id"].tolist()
            for country, group in customers.groupby("customer_country")
        }
        # Reuse real order quantities so live data looks like the history.
        self.quantities = pd.concat(
            pd.read_csv(data_dir / f, usecols=["quantity"])["quantity"]
            for f in config["inventory"]["transaction_files"]
        ).tolist()

        self.pending = {}  # row index -> order number when the restock arrives
        self.order_number = 0

    def stock_event(self, row, event_type, change, now, order_id=None):
        return {
            "event_id": str(uuid.uuid4()),
            "event_time": now,
            "order_id": order_id,  # links a SALE to its order; empty for RESTOCK and SNAPSHOT
            "inventory_id": row["inventory_id"],
            "store_id": row["store_id"],
            "product_id": row["product_id"],
            "event_type": event_type,
            "quantity_change": change,
            "stock_after": row["stock_on_hand"],
            "reorder_point": row["reorder_point"],
            "max_stock": row["max_stock"],
            "stock_status": stock_status(row["stock_on_hand"], row["reorder_point"]),
        }

    def opening_stock_events(self):
        """One SNAPSHOT event per item, so Databricks starts from the full opening stock."""
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        return [self.stock_event(row, "SNAPSHOT", 0, now) for row in self.rows]

    def next_events(self):
        """Return a list of (topic key, event) pairs for one tick."""
        self.order_number += 1
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        events = []

        for i in [i for i, due in self.pending.items() if due <= self.order_number]:
            row = self.rows[i]
            change = row["max_stock"] - row["stock_on_hand"]
            row["stock_on_hand"] = row["max_stock"]
            row["stocked_on"] = now[:10]
            events.append(("inventory", self.stock_event(row, "RESTOCK", change, now)))
            del self.pending[i]

        i = random.choices(range(len(self.rows)), weights=self.weights)[0]
        row = self.rows[i]
        bad = random.random() < self.cfg["bad_record_share"]
        quantity = 0 if bad else min(random.choice(self.quantities), row["stock_on_hand"])

        order_id = str(uuid.uuid4())
        if quantity or bad:
            events.append(("orders", {
                "order_id": order_id,
                "event_time": now,
                "transaction_date": now[:10],
                "stock_date": row["stocked_on"],
                "product_id": row["product_id"],
                "customer_id": random.choice(self.customers[row["store_country"]]),
                "store_id": row["store_id"],
                "quantity": quantity,  # 0 is a deliberate bad record
            }))

        if quantity:
            row["stock_on_hand"] -= quantity
            events.append(("inventory", self.stock_event(row, "SALE", -quantity, now, order_id)))

        if row["stock_on_hand"] <= row["reorder_point"]:
            due = self.order_number + self.cfg["restock_after_orders"]
            self.pending.setdefault(i, due)

        return events


def connect():
    from confluent_kafka import Producer

    load_dotenv(BASE / ".env")
    names = ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET")
    missing = [n for n in names if not os.getenv(n)]
    if missing:
        raise SystemExit("Missing in .env: " + ", ".join(missing))
    return Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.getenv("KAFKA_API_KEY"),
        "sasl.password": os.getenv("KAFKA_API_SECRET"),
        "enable.idempotence": True,  # a retry never creates a duplicate message
    })


def report(error, _message):
    if error:
        print(f"Delivery failed: {error}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--max-orders", type=int, default=0, help="0 = no limit")
    parser.add_argument("--skip-opening-stock", action="store_true",
                        help="do not send the SNAPSHOT events at start")
    args = parser.parse_args()

    config = json.loads((BASE / "config.json").read_text(encoding="utf-8"))
    cfg = config["kafka"]
    store = Store(config)
    producer = None if args.dry_run else connect()

    if cfg.get("send_opening_stock") and not args.skip_opening_stock:
        snapshot = store.opening_stock_events()
        if producer:
            for event in snapshot:
                producer.produce(
                    cfg["topics"]["inventory"],
                    key=str(event["store_id"]),
                    value=json.dumps(event),
                    on_delivery=report,
                )
                producer.poll(0)
            producer.flush(60)
        print(f"Opening stock: {len(snapshot):,} SNAPSHOT events" + ("" if producer else " (dry run, not sent)"))

    try:
        while not args.max_orders or store.order_number < args.max_orders:
            for name, event in store.next_events():
                value = json.dumps(event)
                if producer:
                    producer.produce(
                        cfg["topics"][name],
                        key=str(event["store_id"]),
                        value=value,
                        on_delivery=report,
                    )
                    producer.poll(0)
                print(f"{name}: {value}")
            time.sleep(1 / cfg["orders_per_second"])
    except KeyboardInterrupt:
        print("Stopping...")
    finally:
        if producer:
            unsent = producer.flush(15)
            print(f"Messages not delivered: {unsent}")


if __name__ == "__main__":
    main()
