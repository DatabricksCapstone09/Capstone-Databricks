"""Bronze helpers: Kafka messages and ingestion metadata."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_file_metadata(df: DataFrame, source: str) -> DataFrame:
    """Keep every source column and add when, where and from which file it came."""
    return df.select(
        "*",
        F.current_timestamp().alias("_ingested_at"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_file_modified_at"),
        F.lit(source).alias("_source_system"),
    )


def parse_kafka_messages(raw: DataFrame, schema: str) -> DataFrame:
    """Enforce a fixed schema on the JSON value. Keep the raw text and the Kafka position."""
    text = F.col("value").cast("string")
    return raw.select(
        F.from_json(text, schema).alias("event"),
        text.alias("_raw_value"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_timestamp"),
    ).select(
        "event.*",
        "_raw_value",
        "_kafka_topic",
        "_kafka_partition",
        "_kafka_offset",
        "_kafka_timestamp",
        F.current_timestamp().alias("_ingested_at"),
        F.lit("kafka").alias("_source_system"),
    )
