"""Create store_targets.csv: the monthly sales target of every store for 1998.

This is the external planning file that an analyst joins with Gold data in Lakeflow Designer.
The company did not provide targets, so they are SIMULATED, but with a clear business rule and no random numbers:

- A store with sales in 1997: its own revenue in the same month of 1997, plus the growth goal of its store type.
- A store without sales in 1997: the average 1997 revenue of its store type in that month, plus the same goal.
"""
import json
from pathlib import Path

import pandas as pd

BASE = Path(__file__).resolve().parent


def monthly_revenue(sales, prices):
    sales = sales.merge(prices, on="product_id")
    sales["month"] = pd.to_datetime(sales["transaction_date"], format="%m/%d/%Y").dt.month
    sales["revenue"] = sales["quantity"] * sales["product_retail_price"]
    return sales.groupby(["store_id", "month"], as_index=False)["revenue"].sum()


def build_targets(last_year, stores, cfg):
    """last_year has store_id, month and revenue. stores has store_id and store_type."""
    last_year = last_year.merge(stores, on="store_id")
    type_average = last_year.groupby(["store_type", "month"])["revenue"].mean().rename("type_average")

    plan = stores.merge(pd.DataFrame({"month": range(1, 13)}), how="cross")
    plan = plan.merge(last_year[["store_id", "month", "revenue"]], on=["store_id", "month"], how="left")
    plan = plan.join(type_average, on=["store_type", "month"])

    has_history = plan["revenue"].notna()
    plan["target_basis"] = has_history.map({True: "own sales last year", False: "average of store type"})
    plan["growth_goal_percent"] = plan["store_type"].map(cfg["growth_goal_percent"])
    base = plan["revenue"].fillna(plan["type_average"])
    step = cfg["round_to"]
    plan["sales_target"] = (base * (1 + plan["growth_goal_percent"] / 100) / step).round() * step
    plan["sales_target"] = plan["sales_target"].astype(int)
    plan["month_start"] = [f"{cfg['target_year']}-{month:02d}-01" for month in plan["month"]]
    columns = ["store_id", "month_start", "sales_target", "growth_goal_percent", "target_basis"]
    return plan.sort_values(["store_id", "month"])[columns]


def main():
    config = json.loads((BASE / "config.json").read_text(encoding="utf-8"))
    cfg, inventory = config["store_targets"], config["inventory"]
    data_dir = BASE / config["data_dir"]

    sales = pd.read_csv(data_dir / cfg["last_year_file"])
    prices = pd.read_csv(data_dir / inventory["products_file"], usecols=["product_id", "product_retail_price"])
    stores = pd.read_csv(data_dir / inventory["stores_file"], usecols=["store_id", "store_type"])

    targets = build_targets(monthly_revenue(sales, prices), stores, cfg)
    if targets.isna().any().any():
        raise ValueError("A target is empty. Check that every store type has a growth goal in config.json")
    out = BASE / cfg["output_file"]
    targets.to_csv(out, index=False)
    print(f"Wrote {len(targets):,} rows to {out.name}. Total target: {targets['sales_target'].sum():,}")


if __name__ == "__main__":
    main()
