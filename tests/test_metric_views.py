"""The KPI formulas give the same numbers as the Gold tables."""
import pytest
from local_metric_views import create_views


@pytest.fixture(scope="module", autouse=True)
def views(spark, project, lakehouse):
    create_views(spark, project, lakehouse.names)


def test_total_revenue_equals_the_fact_table(spark, lakehouse):
    view = lakehouse.names.table("semantic", "sales_metrics")
    row = spark.sql(f"SELECT MEASURE(total_revenue) AS revenue, MEASURE(sale_lines) AS sale_lines FROM {view}").first()
    fact = lakehouse.table("gold", "fact_sales").selectExpr("sum(revenue) AS revenue", "count(*) AS sale_lines").first()
    assert (row.revenue, row.sale_lines) == (fact.revenue, fact.sale_lines)


def test_low_stock_items_match_the_alerts(spark, lakehouse):
    names = lakehouse.names
    view = names.table("semantic", "inventory_metrics")
    low = spark.sql(f"SELECT MEASURE(low_stock_items) AS n FROM {view}").first().n
    assert low == spark.read.table(names.table("semantic", "inventory_alerts")).count() == 1
