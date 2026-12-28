"""Custom logging: standard Python logging that also writes to the audit_logs Delta table.

    with AuditLogger(spark, table, "load_mongo") as audit:
        with audit.stage("customers") as stage:
            stage.records = 10281

Each stage writes one row: who ran it, start and end time, status, records processed and, on failure,
the traceback. The table is central: every developer writes to the same one.
"""
import logging
import sys
import traceback
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

AUDIT_SCHEMA = (
    "log_id STRING, user_name STRING, run_id STRING, job_name STRING, stage STRING, level STRING, status STRING, "
    "started_at TIMESTAMP, ended_at TIMESTAMP, duration_seconds DOUBLE, records_processed BIGINT, "
    "message STRING, error_traceback STRING"
)
COLUMNS = [part.strip().split(" ")[0] for part in AUDIT_SCHEMA.split(",")]


def _now():
    return datetime.now(timezone.utc)


class DeltaTableHandler(logging.Handler):
    """Collects log rows and appends them to a Delta table in one write."""

    def __init__(self, spark, table):
        super().__init__(level=logging.INFO)
        self.spark = spark
        self.table = table
        self.rows = []

    def emit(self, record):
        row = getattr(record, "audit", None)
        if row is not None:
            self.rows.append(tuple(row.get(column) for column in COLUMNS))

    def flush(self):
        if self.rows:
            frame = self.spark.createDataFrame(self.rows, AUDIT_SCHEMA)
            frame.write.mode("append").saveAsTable(self.table)
            self.rows = []


class AuditLogger:
    def __init__(self, spark, table, job_name, run_id=None):
        self.job_name = job_name
        self.user_name = spark.sql("SELECT current_user()").first()[0]
        self.run_id = run_id or uuid.uuid4().hex
        self.logger = logging.getLogger(f"maven_market.{job_name}")
        self.logger.setLevel(logging.INFO)
        self.logger.propagate = False
        self.console = logging.StreamHandler(sys.stdout)
        self.console.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
        self.delta = DeltaTableHandler(spark, table)
        self.logger.addHandler(self.console)
        self.logger.addHandler(self.delta)

    def __enter__(self):
        return self

    def __exit__(self, *_error):
        try:
            self.delta.flush()
        finally:
            self.logger.removeHandler(self.console)
            self.logger.removeHandler(self.delta)
        return False

    def info(self, message):
        """Console only. Use stage() for anything worth a row in the table."""
        self.logger.info(message)

    @contextmanager
    def stage(self, name):
        started = _now()
        result = SimpleNamespace(records=None, message=None)
        self.logger.info("%s started", name)
        try:
            yield result
        except Exception as error:
            self._write(logging.ERROR, "FAILED", name, started, result, str(error), traceback.format_exc())
            raise
        self._write(logging.INFO, "SUCCESS", name, started, result, result.message, None)

    def _write(self, level, status, stage, started, result, message, error_traceback):
        ended = _now()
        seconds = round((ended - started).total_seconds(), 3)
        row = {
            "log_id": uuid.uuid4().hex,
            "user_name": self.user_name,
            "run_id": self.run_id,
            "job_name": self.job_name,
            "stage": stage,
            "level": logging.getLevelName(level),
            "status": status,
            "started_at": started,
            "ended_at": ended,
            "duration_seconds": seconds,
            "records_processed": result.records,
            "message": message,
            "error_traceback": error_traceback,
        }
        text = f"{stage} {status} in {seconds}s, records={result.records}" + (f": {message}" if message else "")
        self.logger.log(level, text, extra={"audit": row})
