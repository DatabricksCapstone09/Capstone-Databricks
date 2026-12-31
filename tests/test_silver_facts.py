from datetime import date
from decimal import Decimal

from maven_market.transforms import silver_facts as silver

FORMAT = "M/d/yyyy"


def test_transactions_get_types_dates_and_channel(spark):
    raw = spark.sql("SELECT '1/2/1997' transaction_date, '12/31/1996' stock_date, '869' product_id, "
                    "'3449' customer_id, '6' store_id, '5' quantity, current_timestamp() _ingested_at")
    row = silver.clean_transactions(raw, FORMAT, "historical").first()
    assert (row.transaction_date, row.stock_date) == (date(1997, 1, 2), date(1996, 12, 31))
    assert (row.product_id, row.customer_id, row.store_id, row.quantity) == (869, 3449, 6, 5)
    assert row.sales_channel == "historical" and row.order_id is None


def test_live_orders_have_the_same_columns_as_history(spark):
    history = spark.sql("SELECT '' transaction_date, '' stock_date, '' product_id, '' customer_id, '' store_id, "
                        "'' quantity, current_timestamp() _ingested_at")
    orders = spark.sql("SELECT 'a' order_id, '2026-12-23T05:38:42+00:00' event_time, '2026-12-23' transaction_date, "
                       "'2026-12-01' stock_date, 1 product_id, 2 customer_id, 3 store_id, 4 quantity, "
                       "current_timestamp() _ingested_at")
    live = silver.clean_orders(orders, "live")
    assert live.dtypes == silver.clean_transactions(history, FORMAT, "historical").dtypes
    assert live.selectExpr("unix_timestamp(transaction_ts) AS t").first().t == 1798004322


def test_sales_use_price_and_cost_from_the_product_master(spark):
    sales = spark.sql("SELECT 'a' order_id, current_timestamp() transaction_ts, current_date() transaction_date, "
                      "current_date() stock_date, 1 store_id, id product_id, 1 customer_id, 4 quantity, "
                      "'live' sales_channel, current_timestamp() _ingested_at FROM VALUES (1207), (999) AS t(id)")
    products = spark.sql("SELECT 1207 product_id, 1.89BD product_retail_price, 0.76BD product_cost")
    rows = {r.product_id: r for r in silver.enrich_sales(sales, products).collect()}
    assert (rows[1207].revenue, rows[1207].cost) == (Decimal("7.56"), Decimal("3.04"))
    assert rows[999].unit_price is None


def test_quarantine_names_every_broken_rule(spark):
    raw = spark.sql("SELECT *, 'orders' _kafka_topic, 0 _kafka_partition, 1 _kafka_offset, 'x' _raw_value, "
                    "current_timestamp() _ingested_at "
                    "FROM VALUES (1, 5), (1, 0), (NULL, NULL) AS t(store_id, quantity)")
    rules = {"valid_quantity": "quantity IS NOT NULL AND quantity > 0", "store_present": "store_id IS NOT NULL"}
    rows = sorted(r.failed_rules for r in silver.quarantine(raw, rules).collect())
    assert rows == [["valid_quantity"], ["valid_quantity", "store_present"]]
