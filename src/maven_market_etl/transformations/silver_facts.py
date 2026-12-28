"""Silver: sales (history plus live orders), returns, stock and the quarantine."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from maven_market.config import pipeline_settings
from maven_market.transforms import silver_facts as silver
from maven_market.transforms.common import current_rows

config, names = pipeline_settings(spark)
date_format = config["silver"]["csv_date_format"]
channels = config["silver"]["channels"]
rules = config["silver"]["expectations"]


def current_products():
    return current_rows(spark.read.table(names.silver("products")))


# Sales: one table fed by two streams
dp.create_streaming_table(
    name=names.silver("sales"),
    comment="Historical and live sales with price, cost and revenue",
    expect_all=rules["sales_warn"],
    expect_all_or_drop=rules["sales_drop"],
)


@dp.append_flow(target=names.silver("sales"), name="sales_from_transactions")
def sales_from_transactions():
    rows = spark.readStream.table(names.bronze("transactions"))
    return silver.enrich_sales(
        silver.clean_transactions(rows, date_format, channels["historical"]), current_products()
    )


@dp.append_flow(target=names.silver("sales"), name="sales_from_orders")
def sales_from_orders():
    rows = spark.readStream.table(names.bronze("orders"))
    return silver.enrich_sales(silver.clean_orders(rows, channels["live"]), current_products())


@dp.materialized_view(name=names.silver("returns"), comment="Clean returns")
@dp.expect_all_or_drop(rules["returns_drop"])
def returns():
    return silver.clean_returns(spark.read.table(names.bronze("returns")), date_format)


@dp.table(name=names.silver("inventory_events"), comment="Clean stock events")
@dp.expect_all_or_drop(rules["inventory_events_drop"])
def inventory_events():
    return silver.clean_inventory_events(spark.readStream.table(names.bronze("inventory_events")))


@dp.temporary_view(name="inventory_state")
def inventory_state():
    return silver.inventory_state(spark.readStream.table(names.silver("inventory_events")))


# Current stock: keep only the latest event per store and product (SCD Type 1).
# Events in the same second are ordered by their Kafka offset.
dp.create_streaming_table(name=names.silver("inventory_current"), comment="Latest stock per store and product")
dp.create_auto_cdc_flow(
    target=names.silver("inventory_current"),
    source="inventory_state",
    keys=["inventory_id"],
    sequence_by=F.struct("last_event_time", "kafka_offset"),
    stored_as_scd_type=1,
)

# Quarantine: messages the rules drop stay visible here, with the reason
dp.create_streaming_table(name=names.silver("quarantine"), comment="Rejected Kafka messages and the rules they broke")


@dp.append_flow(target=names.silver("quarantine"), name="quarantine_orders")
def quarantine_orders():
    return silver.quarantine(spark.readStream.table(names.bronze("orders")), rules["sales_drop"])


@dp.append_flow(target=names.silver("quarantine"), name="quarantine_inventory")
def quarantine_inventory():
    return silver.quarantine(spark.readStream.table(names.bronze("inventory_events")), rules["inventory_events_drop"])
