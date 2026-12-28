"""Silver: customers and products with history (SCD Type 2), plus stores, regions and calendar."""
from pyspark import pipelines as dp

from maven_market.config import pipeline_settings
from maven_market.transforms import silver_dimensions as silver

config, names = pipeline_settings(spark)
date_format = config["silver"]["csv_date_format"]


@dp.temporary_view(name="customers_clean")
def customers_clean():
    return silver.clean_customers(spark.readStream.table(names.bronze("customers")), date_format)


@dp.temporary_view(name="products_clean")
def products_clean():
    return silver.clean_products(spark.readStream.table(names.bronze("products")))


def define_history_table(table, source, key):
    """Every load is a full snapshot. Only a changed value creates a new version, not a new load time."""
    dp.create_streaming_table(name=names.silver(table), comment=f"{table} with full history (SCD Type 2)")
    dp.create_auto_cdc_flow(
        target=names.silver(table),
        source=source,
        keys=[key],
        sequence_by="_ingested_at",
        stored_as_scd_type=2,
        track_history_except_column_list=["_ingested_at"],
    )


define_history_table("customers", "customers_clean", "customer_id")
define_history_table("products", "products_clean", "product_id")


@dp.materialized_view(name=names.silver("stores"), comment="Clean stores")
def stores():
    return silver.clean_stores(spark.read.table(names.bronze("stores")), date_format)


@dp.materialized_view(name=names.silver("regions"), comment="Clean regions")
def regions():
    return silver.clean_regions(spark.read.table(names.bronze("regions")))


@dp.materialized_view(name=names.silver("calendar"), comment="Clean source calendar")
def calendar():
    return silver.clean_calendar(spark.read.table(names.bronze("calendar")), date_format)
