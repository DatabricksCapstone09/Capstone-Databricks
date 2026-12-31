from maven_market.transforms import gold_facts as gold


def test_orders_per_minute_counts_only_live_orders(spark):
    sales = spark.sql("SELECT order_id, CAST(ts AS TIMESTAMP) transaction_ts, quantity, revenue, sales_channel "
                      "FROM VALUES ('a', '2026-12-23 05:38:10', 2, 4.0, 'live'), "
                      "('b', '2026-12-23 05:38:50', 1, 2.0, 'live'), "
                      "(NULL, '2026-12-23 05:38:00', 9, 9.0, 'historical') "
                      "AS t(order_id, ts, quantity, revenue, sales_channel)")
    rows = gold.build_orders_per_minute(sales, "live").collect()
    assert len(rows) == 1 and (rows[0].orders, rows[0].units) == (2, 3)


def test_returns_use_the_current_product_version(spark):
    returns = spark.sql("SELECT DATE'1998-05-01' return_date, 7 product_id, 1 store_id, 2 quantity")
    products = spark.sql("SELECT * FROM VALUES (7, 10L, 1.50BD, false), (7, 11L, 2.00BD, true) "
                         "AS t(product_id, product_key, product_retail_price, is_current)")
    stores = spark.sql("SELECT 1 store_id, 'NA' data_region")
    rows = gold.build_fact_returns(returns, products, stores).collect()
    assert [(r.product_key, float(r.return_value), r.date_key) for r in rows] == [(11, 4.0, 19980501)]
