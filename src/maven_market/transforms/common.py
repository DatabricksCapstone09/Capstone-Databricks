"""Small helpers used by the Silver and Gold transforms."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def text_to_date(column, fmt):
    return F.to_date(F.col(column), fmt).alias(column)


def date_key(column):
    """20261224 style integer, the key of dim_date."""
    return F.date_format(column, "yyyyMMdd").cast("int").alias("date_key")


def current_rows(scd2: DataFrame) -> DataFrame:
    """The latest version of each record in an SCD Type 2 table."""
    return scd2.filter(F.col("__END_AT").isNull())
