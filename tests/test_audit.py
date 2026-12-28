import json
from types import SimpleNamespace

import pytest

from maven_market.audit import AUDIT_SCHEMA, AuditLogger
from maven_market.config import Names, load_config
from maven_market.jobs import collect_metrics
from maven_market.jobs.setup import create_objects
from maven_market.transforms.metrics import METRICS_SCHEMA, parse_event_log

TABLE = "audit_test_logs"


@pytest.fixture
def table(spark):
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
    spark.sql(f"CREATE TABLE {TABLE} ({AUDIT_SCHEMA}) USING parquet")
    yield TABLE
    spark.sql(f"DROP TABLE {TABLE}")


def test_stage_writes_success_with_record_count(spark, table):
    with AuditLogger(spark, table, "job", "run-1") as audit, audit.stage("load") as stage:
        stage.records = 5
    row = spark.read.table(table).first()
    assert row.user_name == spark.sql("SELECT current_user()").first()[0]
    assert (row.run_id, row.stage, row.status, row.records_processed) == ("run-1", "load", "SUCCESS", 5)
    assert row.ended_at >= row.started_at


def test_failure_is_logged_with_traceback_and_still_raised(spark, table):
    with pytest.raises(ValueError):
        with AuditLogger(spark, table, "job") as audit, audit.stage("load"):
            raise ValueError("boom")
    row = spark.read.table(table).first()
    assert (row.level, row.status, row.message) == ("ERROR", "FAILED", "boom")
    assert "ValueError: boom" in row.error_traceback


def test_event_log_becomes_metrics(spark):
    flow = json.dumps({"flow_progress": {"status": "COMPLETED", "metrics": {"num_output_rows": 98},
                                         "data_quality": {"dropped_records": 2}}})
    update = json.dumps({"update_progress": {"state": "FAILED"}})
    schema = ("id string, timestamp timestamp, event_type string, level string, message string, details string, "
              "origin struct<update_id string, flow_name string>, error struct<fatal boolean>")
    events = spark.createDataFrame(
        [("1", None, "flow_progress", "INFO", "m", flow, ("u", "cat.silver.sales"), None),
         ("2", None, "update_progress", "ERROR", "failed", update, ("u", None), (True,)),
         ("3", None, "cluster_resources", "INFO", "m", "{}", ("u", None), None)], schema)
    metrics = parse_event_log(events)
    rows = {r.event_id: r for r in metrics.collect()}
    assert set(rows) == {"1", "2"}
    assert (rows["1"].output_rows, rows["1"].dropped_records, rows["1"].error) == (98, 2, None)
    assert rows["2"].status == "FAILED" and "true" in rows["2"].error
    assert metrics.schema.simpleString() == spark.createDataFrame([], METRICS_SCHEMA).schema.simpleString()


def test_collect_metrics_before_the_first_pipeline_run(spark, project, monkeypatch):
    names = Names(load_config(project / "config" / "pipeline_config.json"), "spark_catalog", "first_")
    create_objects(spark, names)
    audit = AuditLogger(spark, names.audit("audit_logs"), "collect_metrics")
    monkeypatch.setattr(collect_metrics, "start", lambda _: SimpleNamespace(spark=spark, names=names, audit=audit))
    collect_metrics.main()
    row = spark.read.table(names.audit("audit_logs")).filter("job_name = 'collect_metrics'").first()
    assert row.status == "SUCCESS" and "never run" in row.message


def test_two_developers_write_to_one_central_log(spark, project):
    config = load_config(project / "config" / "pipeline_config.json")
    for prefix, run in (("one_", "run-one"), ("two_", "run-two")):
        names = Names(config, "spark_catalog", prefix)
        create_objects(spark, names)
        with AuditLogger(spark, names.audit("audit_logs"), "shared_log", run) as audit, audit.stage("load"):
            pass
    rows = spark.read.table("spark_catalog.audit.audit_logs").filter("job_name = 'shared_log'").collect()
    assert {row.run_id for row in rows} == {"run-one", "run-two"}
    assert not spark.catalog.tableExists("spark_catalog.one_audit.audit_logs")


def test_events_are_collected_once(spark, project):
    names = Names(load_config(project / "config" / "pipeline_config.json"), "spark_catalog", "once_")
    create_objects(spark, names)
    schema = ("id string, timestamp timestamp, event_type string, level string, message string, details string, "
              "origin struct<update_id string, flow_name string>, error struct<fatal boolean>")
    events = [("once-1", None, "update_progress", "INFO", "m", "{}", ("u", None), None)]
    spark.createDataFrame(events, schema).write.mode("overwrite").saveAsTable(names.audit("pipeline_event_log"))
    assert collect_metrics.collect(spark, names) == 1
    assert collect_metrics.collect(spark, names) == 0
