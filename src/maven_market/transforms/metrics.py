"""Turn the pipeline event log into simple rows for the Platform Health dashboard."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

METRICS_SCHEMA = (
    "event_id STRING, user_name STRING, event_time TIMESTAMP, update_id STRING, event_type STRING, dataset STRING, "
    "status STRING, output_rows BIGINT, dropped_records BIGINT, message STRING, error STRING"
)
EVENT_TYPES = ["update_progress", "flow_progress"]


def parse_event_log(events: DataFrame) -> DataFrame:
    """One row per pipeline or table progress event. The details column is a JSON string."""

    def detail(path):
        return F.get_json_object(F.col("details"), path)

    return events.filter(F.col("event_type").isin(EVENT_TYPES)).select(
        F.col("id").alias("event_id"),
        F.current_user().alias("user_name"),
        F.col("timestamp").cast("timestamp").alias("event_time"),
        F.col("origin.update_id").alias("update_id"),
        "event_type",
        F.col("origin.flow_name").alias("dataset"),
        F.coalesce(detail("$.update_progress.state"), detail("$.flow_progress.status")).alias("status"),
        detail("$.flow_progress.metrics.num_output_rows").cast("bigint").alias("output_rows"),
        detail("$.flow_progress.data_quality.dropped_records").cast("bigint").alias("dropped_records"),
        "message",
        F.when(F.col("level") == "ERROR", F.to_json("error")).alias("error"),
    )
