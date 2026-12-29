"""Gold: fact and aggregate tables of the star schema."""
from pyspark import pipelines as dp

from maven_market.config import pipeline_settings
from maven_market.transforms import gold_facts as gold

config, names = pipeline_settings(spark)
cluster_by = config["gold"]["cluster_by"]


def read_gold(table):
    return spark.read.table(names.gold(table))


@dp.materialized_view(
    name=names.gold("fact_sales"), comment="One row per sale line", cluster_by=cluster_by["fact_sales"]
)
def fact_sales():
    return gold.build_fact_sales(
        spark.read.table(names.silver("sales")),
        read_gold("dim_customer"),
        read_gold("dim_product"),
        read_gold("dim_store"),
    )


@dp.materialized_view(
    name=names.gold("fact_returns"), comment="One row per return", cluster_by=cluster_by["fact_returns"]
)
def fact_returns():
    return gold.build_fact_returns(
        spark.read.table(names.silver("returns")), read_gold("dim_product"), read_gold("dim_store")
    )


@dp.materialized_view(
    name=names.gold("fact_inventory"),
    comment="Current stock per store and product",
    cluster_by=cluster_by["fact_inventory"],
)
def fact_inventory():
    return gold.build_fact_inventory(
        spark.read.table(names.silver("inventory_current")), read_gold("dim_product"), read_gold("dim_store")
    )


@dp.materialized_view(name=names.gold("agg_orders_per_minute"), comment="Live orders per minute")
def agg_orders_per_minute():
    return gold.build_orders_per_minute(
        spark.read.table(names.silver("sales")), config["silver"]["channels"]["live"]
    )


@dp.materialized_view(name=names.gold("agg_store_sales_monthly"), comment="Monthly sales per store")
def agg_store_sales_monthly():
    return gold.build_store_sales_monthly(read_gold("fact_sales"), read_gold("dim_date"), read_gold("dim_store"))
