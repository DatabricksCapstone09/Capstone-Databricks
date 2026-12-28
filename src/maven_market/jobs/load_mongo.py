"""Job task: copy the MongoDB master collections into Bronze.

Runs before the pipeline, because pipelines cannot use the MongoDB Spark connector.
Every run appends a full snapshot, so Bronze stays append-only and Silver can build the history.
"""
from maven_market.jobs.common import start


def to_rows(documents):
    """Bronze keeps every value as text, like the CSV tables."""
    columns = sorted({key for document in documents for key in document})
    rows = [tuple(None if d.get(c) is None else str(d[c]) for c in columns) for d in documents]
    return columns, rows


def append_snapshot(spark, documents, table):
    from pyspark.sql import functions as F

    if not documents:
        raise ValueError(f"MongoDB returned no documents for {table}. Run local_scripts/load_master_to_mongo.py")
    columns, rows = to_rows(documents)
    frame = spark.createDataFrame(rows, ", ".join(f"`{column}` STRING" for column in columns)).select(
        "*",
        F.current_timestamp().alias("_ingested_at"),
        F.lit("mongodb").alias("_source_system"),
    )
    frame.write.mode("append").option("mergeSchema", "true").saveAsTable(table)
    return len(rows)


def main():
    job = start("load_mongo", "secret-scope")
    mongo = job.config["mongo"]
    with job.audit as audit, audit.stage("load_all"):
        from databricks.sdk.runtime import dbutils
        from pymongo import MongoClient

        uri = dbutils.secrets.get(job.args.secret_scope, mongo["uri_secret_key"])
        client = MongoClient(uri, serverSelectionTimeoutMS=mongo["timeout_ms"])
        client.admin.command("ping")
        for item in mongo["collections"]:
            with audit.stage(item["collection"]) as stage:
                documents = list(client[mongo["database"]][item["collection"]].find({}, {"_id": 0}))
                stage.records = append_snapshot(job.spark, documents, job.names.bronze(item["table"]))
        client.close()


if __name__ == "__main__":
    main()
