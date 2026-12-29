"""Gold logic: the fact and aggregate tables of the star schema."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from maven_market.transforms.common import date_key


def build_fact_sales(sales, dim_customer, dim_product, dim_store) -> DataFrame:
    """One row per sale line, linked to the current customer and product version."""
    customers = dim_customer.filter("is_current").select("customer_id", "customer_key")
    products = dim_product.filter("is_current").select("product_id", "product_key")
    stores = dim_store.select("store_id", "data_region")
    return (
        sales.join(F.broadcast(customers), "customer_id", "left")
        .join(F.broadcast(products), "product_id", "left")
        .join(F.broadcast(stores), "store_id", "left")
        .select(
            date_key("transaction_date"),
            "transaction_ts",
            "order_id",
            "store_id",
            "product_key",
            "customer_key",
            "quantity",
            "unit_price",
            "unit_cost",
            "revenue",
            "cost",
            (F.col("revenue") - F.col("cost")).alias("profit"),
            "sales_channel",
            "data_region",
        )
    )


def build_fact_returns(returns, dim_product, dim_store) -> DataFrame:
    products = dim_product.filter("is_current").select("product_id", "product_key", "product_retail_price")
    stores = dim_store.select("store_id", "data_region")
    return (
        returns.join(F.broadcast(products), "product_id", "left")
        .join(F.broadcast(stores), "store_id", "left")
        .select(
            date_key("return_date"),
            "store_id",
            "product_key",
            F.col("quantity").alias("quantity_returned"),
            (F.col("quantity") * F.col("product_retail_price")).cast("decimal(12,2)").alias("return_value"),
            "data_region",
        )
    )


def build_fact_inventory(inventory_current, dim_product, dim_store) -> DataFrame:
    """Current stock, one row per store and product."""
    products = dim_product.filter("is_current").select("product_id", "product_key", "product_cost")
    stores = dim_store.select("store_id", "data_region")
    return (
        inventory_current.join(F.broadcast(products), "product_id", "left")
        .join(F.broadcast(stores), "store_id", "left")
        .select(
            "inventory_id",
            "store_id",
            "product_key",
            "stock_on_hand",
            "reorder_point",
            "max_stock",
            "stock_status",
            (F.col("stock_on_hand") * F.col("product_cost")).cast("decimal(14,2)").alias("stock_value"),
            "last_event_time",
            "data_region",
        )
    )


def build_orders_per_minute(sales: DataFrame, live_channel: str) -> DataFrame:
    return (
        sales.filter(F.col("sales_channel") == live_channel)
        .groupBy(F.date_trunc("minute", "transaction_ts").alias("minute"))
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("revenue").alias("revenue"),
        )
    )


def build_store_sales_monthly(fact_sales, dim_date, dim_store) -> DataFrame:
    """Monthly sales per store: the input for the Lakeflow Designer targets workflow."""
    stores = dim_store.select("store_id", "store_name", "store_country")
    return (
        fact_sales.join(dim_date.select("date_key", "month_start"), "date_key")
        .join(stores, "store_id")
        .groupBy("month_start", "store_id", "store_name", "store_country", "data_region")
        .agg(
            F.sum("revenue").alias("revenue"),
            F.sum("profit").alias("profit"),
            F.sum("quantity").alias("units"),
        )
    )
