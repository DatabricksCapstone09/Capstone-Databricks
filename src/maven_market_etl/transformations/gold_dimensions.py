"""Gold: dimension tables of the star schema."""
from pyspark import pipelines as dp

from maven_market.config import pipeline_settings
from maven_market.transforms import gold_dimensions as gold

config, names = pipeline_settings(spark)
region_map = config["gold"]["data_region_by_country"]


@dp.materialized_view(name=names.gold("dim_date"), comment="Date dimension")
def dim_date():
    dates = config["gold"]["dim_date"]
    return gold.build_dim_date(spark, spark.read.table(names.silver("calendar")), dates["start"], dates["end"])


@dp.materialized_view(name=names.gold("dim_store"), comment="Store dimension with sales region and data_region")
def dim_store():
    return gold.build_dim_store(
        spark.read.table(names.silver("stores")), spark.read.table(names.silver("regions")), region_map
    )


@dp.materialized_view(name=names.gold("dim_customer"), comment="Customer dimension, one row per version")
def dim_customer():
    return gold.build_dim_customer(spark.read.table(names.silver("customers")), region_map)


@dp.materialized_view(name=names.gold("dim_product"), comment="Product dimension, one row per version")
def dim_product():
    return gold.build_dim_product(spark.read.table(names.silver("products")))
