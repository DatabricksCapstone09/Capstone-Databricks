"""Silver logic for sales, returns, stock events and the quarantine."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from maven_market.transforms.common import text_to_date


def clean_transactions(df: DataFrame, fmt: str, channel: str) -> DataFrame:
    """Historical POS rows. The source has a date but no order id and no time."""
    return df.select(
        F.lit(None).cast("string").alias("order_id"),
        F.to_date("transaction_date", fmt).cast("timestamp").alias("transaction_ts"),
        text_to_date("transaction_date", fmt),
        text_to_date("stock_date", fmt),
        F.col("store_id").cast("int"),
        F.col("product_id").cast("int"),
        F.col("customer_id").cast("int"),
        F.col("quantity").cast("int"),
        F.lit(channel).alias("sales_channel"),
        "_ingested_at",
    )


def clean_orders(df: DataFrame, channel: str) -> DataFrame:
    """Live orders from Kafka, in the same shape as the historical rows."""
    return df.select(
        "order_id",
        F.to_timestamp("event_time").alias("transaction_ts"),
        F.to_date("transaction_date").alias("transaction_date"),
        F.to_date("stock_date").alias("stock_date"),
        "store_id",
        "product_id",
        "customer_id",
        "quantity",
        F.lit(channel).alias("sales_channel"),
        "_ingested_at",
    )


def enrich_sales(sales: DataFrame, products_current: DataFrame) -> DataFrame:
    """Join the stream with the static product master to add price, cost and revenue."""
    prices = products_current.select(
        "product_id",
        F.col("product_retail_price").alias("unit_price"),
        F.col("product_cost").alias("unit_cost"),
    )
    return sales.join(F.broadcast(prices), "product_id", "left").select(
        "order_id",
        "transaction_ts",
        "transaction_date",
        "stock_date",
        "store_id",
        "product_id",
        "customer_id",
        "quantity",
        "unit_price",
        "unit_cost",
        (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)").alias("revenue"),
        (F.col("quantity") * F.col("unit_cost")).cast("decimal(12,2)").alias("cost"),
        "sales_channel",
        "_ingested_at",
    )


def clean_returns(df: DataFrame, fmt: str) -> DataFrame:
    return df.select(
        text_to_date("return_date", fmt),
        F.col("product_id").cast("int"),
        F.col("store_id").cast("int"),
        F.col("quantity").cast("int"),
    )


def clean_inventory_events(df: DataFrame) -> DataFrame:
    return df.select(
        "event_id",
        F.to_timestamp("event_time").alias("event_time"),
        "order_id",
        "inventory_id",
        "store_id",
        "product_id",
        "event_type",
        "quantity_change",
        "stock_after",
        "reorder_point",
        "max_stock",
        "stock_status",
        F.col("_kafka_offset").alias("kafka_offset"),
    )


def inventory_state(events: DataFrame) -> DataFrame:
    """Each event already carries the stock after it, so the latest event is the current stock."""
    return events.select(
        "inventory_id",
        "store_id",
        "product_id",
        F.col("stock_after").alias("stock_on_hand"),
        "reorder_point",
        "max_stock",
        "stock_status",
        F.col("event_time").alias("last_event_time"),
        "kafka_offset",
    )


def quarantine(df: DataFrame, rules: dict) -> DataFrame:
    """Kafka messages that break at least one drop rule, with the names of the broken rules."""
    broken = [F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(name)) for name, rule in rules.items()]
    return (
        df.withColumn("failed_rules", F.array_compact(F.array(*broken)))
        .filter(F.size("failed_rules") > 0)
        .select(
            F.col("_kafka_topic").alias("topic"),
            F.col("_kafka_partition").alias("kafka_partition"),
            F.col("_kafka_offset").alias("kafka_offset"),
            "failed_rules",
            F.col("_raw_value").alias("raw_value"),
            "_ingested_at",
        )
    )
