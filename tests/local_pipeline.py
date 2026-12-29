"""Run the real pipeline files on a laptop or in CI, without Databricks.

It imitates the small part of Lakeflow that the project uses:
- `dp` functions with the arguments from the Databricks reference, so a wrong argument fails here too
- Auto Loader and Kafka sources, read from local folders with real Structured Streaming and checkpoints
- expectations, append flows and AUTO CDC (SCD Type 1 and 2)
Tables are refreshed in dependency order. It does not test compute, permissions or connections.
"""
import runpy
import shutil
import sys
import types
from collections import defaultdict
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

KAFKA_SCHEMA = "key BINARY, value STRING, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP"


class LocalPipeline:
    def __init__(self, spark, transformations, conf, landing, kafka, work, secrets=None):
        self.spark = spark
        self.files = sorted(Path(transformations).glob("*.py"))
        self.conf = conf
        self.landing, self.kafka, self.work = Path(landing), Path(kafka), Path(work)
        self.secrets = secrets or {}
        self.datasets, self.views = {}, {}
        self.dropped, self.warned = defaultdict(int), defaultdict(int)
        self.done, self.running = set(), []
        self._load()

    # ---- the dp module ------------------------------------------------------------
    def _define(self, name, kind, function=None, rules=None):
        if name in self.datasets:
            raise ValueError(f"{name} is defined twice")
        self.datasets[name] = {"kind": kind, "function": function, "flows": [], "rules": rules or {}}

    def _module(self):
        dp = types.ModuleType("pyspark.pipelines")

        def dataset(kind):
            def decorator_factory(*, name=None, comment=None, spark_conf=None, table_properties=None,
                                  partition_cols=None, cluster_by=None, cluster_by_auto=False, schema=None,
                                  row_filter=None, private=False):
                def register(function):
                    self._define(name or function.__name__, kind, function, getattr(function, "_rules", None))
                    return function
                return register
            return decorator_factory

        def rule_decorator(action):
            def with_rules(rules):
                def attach(function):
                    function._rules = {**getattr(function, "_rules", {}), action: rules}
                    return function
                return attach
            return with_rules

        def temporary_view(*, name=None, comment=None, spark_conf=None):
            def register(function):
                self.views[name or function.__name__] = function
                return function
            return register

        def create_streaming_table(name, comment=None, spark_conf=None, table_properties=None, partition_cols=None,
                                   cluster_by=None, cluster_by_auto=False, schema=None, expect_all=None,
                                   expect_all_or_drop=None, expect_all_or_fail=None, row_filter=None):
            rules = {"warn": expect_all, "drop": expect_all_or_drop, "fail": expect_all_or_fail}
            self._define(name, "streaming", rules={key: value for key, value in rules.items() if value})

        def append_flow(*, target, name=None, once=False, spark_conf=None, comment=None):
            def register(function):
                self.datasets[target]["flows"].append(("append", name or function.__name__, function))
                return function
            return register

        def create_auto_cdc_flow(target, source, keys, sequence_by, ignore_null_updates=False, apply_as_deletes=None,
                                 apply_as_truncates=None, column_list=None, except_column_list=None,
                                 stored_as_scd_type=1, track_history_column_list=None,
                                 track_history_except_column_list=None, name=None, once=False):
            sequence = F.col(sequence_by) if isinstance(sequence_by, str) else sequence_by
            options = (keys, sequence, stored_as_scd_type, track_history_except_column_list or [])
            self.datasets[target]["flows"].append(("cdc", source, options))

        dp.table, dp.materialized_view = dataset("streaming"), dataset("view")
        dp.temporary_view, dp.create_streaming_table = temporary_view, create_streaming_table
        dp.append_flow, dp.create_auto_cdc_flow = append_flow, create_auto_cdc_flow
        dp.expect_all, dp.expect_all_or_drop = rule_decorator("warn"), rule_decorator("drop")
        dp.expect_all_or_fail = rule_decorator("fail")
        return dp

    def _load(self):
        import pyspark

        fake, missing = self._module(), object()
        old_module, old_attribute = sys.modules.get("pyspark.pipelines"), getattr(pyspark, "pipelines", missing)
        sys.modules["pyspark.pipelines"], pyspark.pipelines = fake, fake
        secrets = types.SimpleNamespace(get=lambda scope, key: self.secrets[key])
        try:
            for path in self.files:
                runpy.run_path(
                    str(path), {"spark": _Spark(self), "dbutils": types.SimpleNamespace(secrets=secrets)}
                )
        finally:
            if old_module is None:
                del sys.modules["pyspark.pipelines"]
            else:
                sys.modules["pyspark.pipelines"] = old_module
            if old_attribute is missing:
                del pyspark.pipelines
            else:
                pyspark.pipelines = old_attribute

    # ---- execution ------------------------------------------------------------------
    def run(self):
        """One triggered update: refresh every table once."""
        self.done, self.dropped, self.warned = set(), defaultdict(int), defaultdict(int)
        for name in self.datasets:
            self.refresh(name)

    def refresh(self, name):
        if name in self.done:
            return
        if name in self.running:
            raise RuntimeError(f"Circular dependency: {self.running + [name]}")
        self.running.append(name)
        item = self.datasets[name]
        if item["kind"] == "view":
            self._overwrite(name, self._apply_rules(name, item["function"]()))
        else:
            flows = item["flows"] or [("append", "main", item["function"])]
            for kind, flow, detail in flows:
                if kind == "append":
                    self._stream(name, flow, detail(), lambda batch: self._append(name, batch))
                else:
                    self._cdc(name, flow, *detail)
        self.running.remove(name)
        self.done.add(name)

    def _stream(self, name, flow, frame, write):
        if not frame.isStreaming:
            raise ValueError(f"{name}/{flow}: a streaming table needs a streaming source")
        checkpoint = self.work / "checkpoints" / name / flow
        query = (
            frame.writeStream.option("checkpointLocation", str(checkpoint))
            .trigger(availableNow=True)
            .foreachBatch(lambda batch, _: write(batch))
            .start()
        )
        query.awaitTermination()
        if not self.spark.catalog.tableExists(name):
            write(self.spark.createDataFrame([], frame.schema))
        self.spark.catalog.refreshTable(name)  # the stream wrote in its own session
        self.spark.catalog.refreshTable(name)  # the stream wrote files that this session has not seen

    def _append(self, name, batch):
        batch = self._apply_rules(name, batch)
        batch.write.mode("append").format("parquet").saveAsTable(name)

    def _apply_rules(self, name, frame):
        rules = self.datasets[name]["rules"]
        if not rules:
            return frame
        frame = frame.localCheckpoint()
        for rule in rules.get("warn", {}).values():
            self.warned[name] += frame.filter(~F.coalesce(F.expr(rule), F.lit(False))).count()
        blocking = {**rules.get("drop", {}), **rules.get("fail", {})}
        if not blocking:
            return frame
        condition = F.expr(" AND ".join(f"coalesce({rule}, false)" for rule in blocking.values()))
        bad = frame.filter(~condition).count()
        if bad and rules.get("fail"):
            raise ValueError(f"{name}: {bad} rows broke a fail rule")
        self.dropped[name] += bad
        return frame.filter(condition)

    def _overwrite(self, name, frame):
        """Write next to the table first, because a table cannot be overwritten while it is read."""
        temporary = self.work / "tmp" / name
        frame.write.mode("overwrite").parquet(str(temporary))
        self.spark.sql(f"DROP TABLE IF EXISTS {name}")
        self.spark.read.parquet(str(temporary)).write.format("parquet").saveAsTable(name)
        shutil.rmtree(temporary)

    def _cdc(self, name, source, keys, sequence, scd_type, untracked):
        """Keep all changes in a history folder and rebuild the target from it."""
        history = self.work / "cdc" / name
        self._stream_to_folder(name, source, self.views[source](), history)
        changes = self.spark.read.parquet(str(history)).withColumn("_seq", sequence)
        latest_first = Window.partitionBy(*keys).orderBy(F.col("_seq").desc())
        if scd_type == 1:
            result = changes.withColumn("_n", F.row_number().over(latest_first)).filter("_n = 1").drop("_n", "_seq")
        else:
            oldest_first = Window.partitionBy(*keys).orderBy("_seq")
            tracked = [c for c in changes.columns if c not in (*keys, *untracked, "_seq")]
            state = F.struct(*tracked)
            versions = (
                changes.withColumn("_state", state)
                .withColumn("_first", F.row_number().over(oldest_first) == 1)
                .withColumn("_changed", ~F.col("_state").eqNullSafe(F.lag("_state").over(oldest_first)))
                .withColumn("_changed", F.col("_first") | F.col("_changed"))
                .filter("_changed")
            )
            result = (
                versions.withColumn("__START_AT", F.col("_seq"))
                .withColumn("__END_AT", F.lead("_seq").over(oldest_first))
                .drop("_state", "_first", "_changed", "_seq")
            )
        self._overwrite(name, result)

    def _stream_to_folder(self, name, flow, frame, folder):
        query = (
            frame.writeStream.option("checkpointLocation", str(self.work / "checkpoints" / name / flow))
            .trigger(availableNow=True)
            .foreachBatch(lambda batch, _: batch.write.mode("append").parquet(str(folder)))
            .start()
        )
        query.awaitTermination()


class _Spark:
    """The `spark` object that the pipeline files see."""

    def __init__(self, pipeline):
        self._pipeline = pipeline
        self.conf = types.SimpleNamespace(get=lambda key, default=None: pipeline.conf.get(key, default))

    def __getattr__(self, name):
        return getattr(self._pipeline.spark, name)

    def _table(self, reader, name):
        if name in self._pipeline.datasets:
            self._pipeline.refresh(name)
        return reader.table(name)

    @property
    def read(self):
        return types.SimpleNamespace(table=lambda name: self._table(self._pipeline.spark.read, name))

    @property
    def readStream(self):  # noqa: N802 - same name as in Spark
        return _StreamReader(self)


class _StreamReader:
    def __init__(self, spark):
        self._spark, self._format, self._options = spark, None, {}

    def table(self, name):
        pipeline = self._spark._pipeline
        if name in pipeline.datasets:
            pipeline.refresh(name)
        return pipeline.spark.readStream.table(name)

    def format(self, name):
        self._format = name
        return self

    def option(self, key, value):
        self._options[key] = value
        return self

    def options(self, **values):
        self._options.update(values)
        return self

    def load(self, path=None):
        pipeline = self._spark._pipeline
        reader = pipeline.spark.readStream
        if self._format == "cloudFiles":
            folder = pipeline.landing / path.rstrip("/").rsplit("/", 1)[1]
            columns = pipeline.spark.read.option("header", True).csv(str(folder)).columns
            schema = ", ".join(f"`{column}` STRING" for column in columns)
            return reader.schema(schema).option("header", True).csv(str(folder))
        if self._format == "kafka":
            for key in ("kafka.bootstrap.servers", "kafka.sasl.jaas.config", "subscribe"):
                if not self._options.get(key):
                    raise ValueError(f"Kafka option {key} is missing")
            rows = reader.schema(KAFKA_SCHEMA).json(str(pipeline.kafka / self._options["subscribe"]))
            return rows.withColumn("value", F.col("value").cast("binary"))
        raise ValueError(f"Unsupported source {self._format}")
