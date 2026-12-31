"""Job task: create the schemas and the audit tables. Safe to run every time."""
import csv

from maven_market.audit import AUDIT_SCHEMA
from maven_market.jobs.common import start
from maven_market.transforms.metrics import METRICS_SCHEMA


def read_region_mapping(path, allowed):
    with open(path, encoding="utf-8", newline="") as file:
        rows = [(row["user_email"].strip().lower(), row["data_region"].strip()) for row in csv.DictReader(file)]
    unknown = {region for _, region in rows} - set(allowed)
    if unknown:
        raise ValueError(f"Unknown data_region in {path}: {sorted(unknown)}. Allowed: {sorted(allowed)}")
    return rows


def create_objects(spark, names):
    for layer in names.config["schemas"]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {names.schema(layer)}")
    # Central log: one place for all developers. Append only, so nobody can change or delete a log row.
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {names.central_audit_schema}")
    for table, schema in (("audit_logs", AUDIT_SCHEMA), ("pipeline_metrics", METRICS_SCHEMA)):
        if not spark.catalog.tableExists(names.audit(table)):
            spark.sql(f"CREATE TABLE IF NOT EXISTS {names.audit(table)} ({schema}) "
                      "TBLPROPERTIES ('delta.appendOnly' = 'true')")
    # Lakeflow Designer fills this table. It exists from the start, so the dashboard also works before that.
    designer = names.config["designer"]
    output = names.table("semantic", designer["output_table"])
    spark.sql(f"CREATE TABLE IF NOT EXISTS {output} ({designer['output_schema']})")


def main():
    job = start("setup")
    create_objects(job.spark, job.names)
    with job.audit as audit, audit.stage("user_region_mapping") as stage:
        governance = job.config["governance"]
        allowed = [*governance["governed_tags"]["data_region"], governance["all_regions_value"]]
        rows = read_region_mapping(job.project / "config" / "user_region_mapping.csv", allowed)
        frame = job.spark.createDataFrame(rows, "user_email STRING, data_region STRING")
        frame.write.mode("overwrite").saveAsTable(job.names.audit("user_region_mapping"))
        stage.records = len(rows)


if __name__ == "__main__":
    main()
