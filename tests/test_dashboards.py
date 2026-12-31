"""Run every dashboard query on the sample lakehouse and check that the widgets use existing columns."""
import json
import re
from pathlib import Path

import pytest
from local_metric_views import create_views

FILES = Path(__file__).resolve().parent.parent / "src" / "dashboards"
DASHBOARDS = sorted(path.name.removesuffix(".lvdash.json") for path in FILES.glob("*.lvdash.json"))


@pytest.fixture(scope="module", autouse=True)
def views(spark, project, lakehouse):
    create_views(spark, project, lakehouse.names)


@pytest.mark.parametrize("dashboard", DASHBOARDS)
def test_dashboard_queries_and_widgets(spark, lakehouse, dashboard):
    content = json.loads((FILES / f"{dashboard}.lvdash.json").read_text())
    layer = "audit" if dashboard == "platform_health" else "semantic"
    spark.sql(f"USE {lakehouse.names.schema(layer)}")
    try:
        columns = {}
        for dataset in content["datasets"]:
            frame = spark.sql("".join(dataset["queryLines"]))
            frame.collect()
            columns[dataset["name"]] = set(frame.columns)
    finally:
        spark.sql("USE spark_catalog.default")
    for page in content["pages"]:
        for item in page["layout"]:
            for query in item["widget"].get("queries", []):
                for field in query["query"]["fields"]:
                    for column in re.findall(r"`(\w+)`", field["expression"]):
                        assert column in columns[query["query"]["datasetName"]] | {"associative_filter_predicate_group"}
