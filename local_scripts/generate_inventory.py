"""Create inventory.csv: the opening stock for every store and product.

Sales speed and last stock date come from the transaction history.
Stock levels are SIMULATED, because the source data has none.
"""
import json
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

BASE = Path(__file__).resolve().parent


def main():
    config = json.loads((BASE / "config.json").read_text(encoding="utf-8"))
    cfg = config["inventory"]
    data_dir = BASE / config["data_dir"]

    products = pd.read_csv(
        data_dir / cfg["products_file"],
        usecols=["product_id", "product_cost"],
    )
    stores = pd.read_csv(
        data_dir / cfg["stores_file"],
        usecols=["store_id", "region_id"],
    )
    returns = pd.read_csv(data_dir / cfg["returns_file"])
    returns["return_date"] = pd.to_datetime(returns["return_date"], format="%m/%d/%Y")
    sales = pd.concat(
        [pd.read_csv(data_dir / f) for f in cfg["transaction_files"]],
        ignore_index=True,
    )
    for col in ("transaction_date", "stock_date"):
        sales[col] = pd.to_datetime(sales[col], format="%m/%d/%Y")

    keys = ["store_id", "product_id"]
    recent = sales[sales["transaction_date"].dt.year == cfg["velocity_year"]]
    units = recent.groupby(keys)["quantity"].sum().rename("units_sold")
    last_stock = sales.groupby(keys)["stock_date"].max().rename("last_stock_date")

    returned = returns[returns["return_date"].dt.year == cfg["velocity_year"]]
    returned = returned.groupby(keys)["quantity"].sum().rename("units_returned")

    inv = stores.merge(products, how="cross")
    inv = inv.join(units, on=keys).join(last_stock, on=keys).join(returned, on=keys)
    for col in ("units_sold", "units_returned"):
        inv[col] = inv[col].fillna(0).astype(int)

    daily_sales = inv["units_sold"] / 365
    inv["avg_daily_sales"] = daily_sales.round(4)
    inv["reorder_point"] = (
        cfg["min_reorder_point"] + np.ceil(daily_sales * cfg["cover_days"])
    ).astype(int)
    inv["max_stock"] = inv["reorder_point"] * cfg["max_stock_multiplier"]

    # Most rows are healthy; a small share starts low so alerts have data.
    rng = np.random.default_rng(cfg["seed"])
    is_low = rng.random(len(inv)) < cfg["low_stock_share"]
    healthy = rng.integers(inv["reorder_point"] + 1, inv["max_stock"] + 1)
    low = rng.integers(0, inv["reorder_point"] + 1)
    inv["stock_on_hand"] = np.where(is_low, low, healthy)

    low_now = inv["stock_on_hand"] <= inv["reorder_point"]
    inv["reorder_qty"] = np.where(low_now, inv["max_stock"] - inv["stock_on_hand"], 0)
    inv["stock_status"] = np.select(
        [inv["stock_on_hand"] == 0, low_now], ["OUT_OF_STOCK", "LOW"], default="OK"
    )
    inv["stock_value"] = (inv["stock_on_hand"] * inv["product_cost"]).round(2)
    inv["inventory_id"] = (
        inv["store_id"].astype(str) + "-" + inv["product_id"].astype(str)
    )
    inv["snapshot_date"] = date.today().isoformat()

    columns = [
        "inventory_id", "store_id", "region_id", "product_id",
        "avg_daily_sales", "units_sold", "units_returned", "last_stock_date",
        "stock_on_hand", "reorder_point", "max_stock", "reorder_qty",
        "stock_status", "stock_value", "snapshot_date",
    ]
    out = BASE / cfg["output_file"]
    inv[columns].to_csv(out, index=False, date_format="%Y-%m-%d")

    alerts = (inv["stock_on_hand"] <= inv["reorder_point"]).sum()
    print(f"Wrote {len(inv):,} rows to {out.name}")
    print(f"Rows at or below reorder point: {alerts:,}")


if __name__ == "__main__":
    main()
