"""Gold logic: the dimension tables of the star schema."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from maven_market.transforms.common import date_key


def data_region(country_column, mapping):
    """Country to data_region (NA, EU, APAC). An unmapped country stays empty, so it is noticed."""
    pairs = [F.lit(value) for item in mapping.items() for value in item]
    return F.create_map(*pairs)[F.col(country_column)].alias("data_region")


def build_dim_date(spark: SparkSession, calendar: DataFrame, start: str, end: str) -> DataFrame:
    """The provided calendar (1997-1998) plus generated days, so live orders also have a date."""
    generated = spark.range(1).select(
        F.explode(F.sequence(F.to_date(F.lit(start)), F.to_date(F.lit(end)))).alias("date")
    )
    return (
        calendar.select("date")
        .union(generated)
        .distinct()
        .select(
            date_key("date"),
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.trunc("date", "month").alias("month_start"),
            F.weekofyear("date").alias("week_of_year"),
            F.dayofmonth("date").alias("day_of_month"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        )
    )


def build_dim_store(stores: DataFrame, regions: DataFrame, region_map: dict) -> DataFrame:
    return stores.join(regions, "region_id", "left").select(
        "store_id",
        "store_name",
        "store_type",
        "store_street_address",
        "store_city",
        "store_state",
        "store_country",
        "store_phone",
        "first_opened_date",
        "last_remodel_date",
        "total_sqft",
        "grocery_sqft",
        "region_id",
        "sales_district",
        "sales_region",
        data_region("store_country", region_map),
    )


def _versions():
    return [
        F.col("__START_AT").alias("valid_from"),
        F.col("__END_AT").alias("valid_to"),
        F.col("__END_AT").isNull().alias("is_current"),
    ]


def build_dim_customer(customers: DataFrame, region_map: dict) -> DataFrame:
    """One row per customer version. The birth date is text here, so the mask can show 1961-**-**."""
    return customers.select(
        F.xxhash64("customer_id", "__START_AT").alias("customer_key"),
        "customer_id",
        "customer_acct_num",
        "first_name",
        "last_name",
        "customer_address",
        "customer_city",
        "customer_state_province",
        "customer_postal_code",
        "customer_country",
        F.date_format("birthdate", "yyyy-MM-dd").alias("birthdate"),
        F.year("birthdate").alias("birth_year"),
        "marital_status",
        "yearly_income",
        "gender",
        "total_children",
        "num_children_at_home",
        "education",
        "acct_open_date",
        "member_card",
        "occupation",
        "homeowner",
        data_region("customer_country", region_map),
        *_versions(),
    )


def build_dim_product(products: DataFrame) -> DataFrame:
    return products.select(
        F.xxhash64("product_id", "__START_AT").alias("product_key"),
        "product_id",
        "product_brand",
        "product_name",
        "product_sku",
        "product_retail_price",
        "product_cost",
        "product_weight",
        "recyclable",
        "low_fat",
        *_versions(),
    )
