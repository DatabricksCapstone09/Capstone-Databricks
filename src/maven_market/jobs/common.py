"""Shared start-up code of the job tasks."""
import argparse
from pathlib import Path
from types import SimpleNamespace

from maven_market.audit import AuditLogger
from maven_market.config import Names, load_config


def start(job_name, *extra_arguments):
    """Read the task parameters and return the config, names, Spark session and audit logger."""
    parser = argparse.ArgumentParser()
    for name in ("project-path", "catalog", *extra_arguments):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--schema-prefix", default="")
    parser.add_argument("--run-id", default=None)
    args, _ = parser.parse_known_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    project = Path(args.project_path)
    config = load_config(project / "config" / "pipeline_config.json")
    names = Names(config, args.catalog, args.schema_prefix)
    audit = AuditLogger(spark, names.audit("audit_logs"), job_name, args.run_id)
    return SimpleNamespace(args=args, project=project, config=config, names=names, spark=spark, audit=audit)
