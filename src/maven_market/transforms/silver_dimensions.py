"""Silver logic for customers, products, stores, regions and the calendar.

Every function takes and returns DataFrames, so it can be unit tested without Databricks.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from maven_market.transforms.common import text_to_date


def clean_customers(df: DataFrame, fmt: str) -> DataFrame:
    return df.select(
        F.col("customer_id").cast("int"),
        "customer_acct_num",
        "first_name",
        "last_name",
        "customer_address",
        "customer_city",
        "customer_state_province",
        "customer_postal_code",
        "customer_country",
        text_to_date("birthdate", fmt),
        "marital_status",
        "yearly_income",
        "gender",
        F.col("total_children").cast("int"),
        F.col("num_children_at_home").cast("int"),
        "education",
        text_to_date("acct_open_date", fmt),
        "member_card",
        "occupation",
        (F.col("homeowner") == "Y").alias("homeowner"),
        "_ingested_at",
    )


def clean_products(df: DataFrame) -> DataFrame:
    """recyclable and low_fat are 1 or blank in the source; blank means no."""
    return df.select(
        F.col("product_id").cast("int"),
        "product_brand",
        "product_name",
        "product_sku",
        F.col("product_retail_price").cast("decimal(10,2)"),
        F.col("product_cost").cast("decimal(10,2)"),
        F.col("product_weight").cast("double"),
        F.coalesce(F.col("recyclable").cast("int") == 1, F.lit(False)).alias("recyclable"),
        F.coalesce(F.col("low_fat").cast("int") == 1, F.lit(False)).alias("low_fat"),
        "_ingested_at",
    )


def clean_stores(df: DataFrame, fmt: str) -> DataFrame:
    return df.select(
        F.col("store_id").cast("int"),
        F.col("region_id").cast("int"),
        "store_type",
        "store_name",
        "store_street_address",
        "store_city",
        "store_state",
        "store_country",
        "store_phone",
        text_to_date("first_opened_date", fmt),
        text_to_date("last_remodel_date", fmt),
        F.col("total_sqft").cast("int"),
        F.col("grocery_sqft").cast("int"),
    ).dropDuplicates(["store_id"])


def clean_regions(df: DataFrame) -> DataFrame:
    return df.select(F.col("region_id").cast("int"), "sales_district", "sales_region").dropDuplicates(["region_id"])


def clean_calendar(df: DataFrame, fmt: str) -> DataFrame:
    return df.select(text_to_date("date", fmt)).filter("date IS NOT NULL").distinct()
