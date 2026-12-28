"""Job task: copy new pipeline events into the central pipeline_metrics table. Runs even if the pipeline failed."""
from pyspark.sql import functions as F

from maven_market.jobs.common import start
from maven_market.transforms.metrics import parse_event_log


def collect(spark, names):
    target = names.audit("pipeline_metrics")
    rows = parse_event_log(spark.read.table(names.audit("pipeline_event_log")))
    # Only the rows of this user: a teammate can write to the same table at the same moment.
    mine = spark.read.table(target).filter(F.col("user_name") == F.current_user())
    new = rows.join(mine.select("event_id"), "event_id", "left_anti").dropDuplicates(["event_id"])
    before = mine.count()
    new.write.mode("append").saveAsTable(target)
    return spark.read.table(target).filter(F.col("user_name") == F.current_user()).count() - before


def main():
    job = start("collect_metrics")
    with job.audit as audit, audit.stage("pipeline_metrics") as stage:
        if job.spark.catalog.tableExists(job.names.audit("pipeline_event_log")):
            stage.records = collect(job.spark, job.names)
        else:
            stage.message = "No event log yet, because the pipeline has never run"


if __name__ == "__main__":
    main()
