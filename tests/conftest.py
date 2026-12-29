"""Local Spark session for the tests. No Databricks workspace is needed."""
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

PROJECT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def project():
    return PROJECT


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]")
        .appName("maven_market_tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def lakehouse(spark, project, tmp_path_factory):
    """Bronze, Silver and Gold built from fixtures/ by the real pipeline files."""
    from sample_lakehouse import build_lakehouse

    return build_lakehouse(spark, project, tmp_path_factory.mktemp("pipeline"))
