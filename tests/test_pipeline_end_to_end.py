"""Checks on the tables that the real pipeline files build from the sample data."""


def test_every_configured_table_exists(spark, lakehouse):
    for layer in ("bronze", "silver", "gold"):
        for key in lakehouse.config["tables"][layer]:
            assert spark.catalog.tableExists(lakehouse.names.table(layer, key)), f"{layer}.{key}"


def test_sales_combine_history_and_live_orders_once(lakehouse):
    rows = lakehouse.table("silver", "sales").groupBy("sales_channel").count().collect()
    counts = {r["sales_channel"]: r["count"] for r in rows}
    assert counts == {"historical": lakehouse.table("bronze", "transactions").count(), "live": 3}


def test_bad_messages_are_dropped_and_quarantined(lakehouse):
    assert lakehouse.dropped[lakehouse.names.silver("sales")] == 2
    rows = {r.kafka_offset: r.failed_rules for r in lakehouse.table("silver", "quarantine").collect()}
    assert rows[2] == ["valid_quantity"] and "store_present" in rows[3] and len(rows) == 2


def test_only_the_changed_customer_has_history(lakehouse):
    dim = lakehouse.table("gold", "dim_customer")
    assert dim.count() == len(lakehouse.customers) + 1
    versions = dim.filter(f"customer_id = {lakehouse.customer['customer_id']}").orderBy("valid_from").collect()
    assert [v.is_current for v in versions] == [False, True]
    assert versions[0].valid_to == versions[1].valid_from
    assert versions[1].member_card == lakehouse.customer["member_card"]


def test_current_stock_is_the_latest_event(lakehouse):
    rows = lakehouse.table("gold", "fact_inventory").collect()
    assert [(r.stock_on_hand, r.stock_status) for r in rows] == [(3, "LOW")]


def test_facts_link_to_every_dimension(lakehouse):
    sales = lakehouse.table("gold", "fact_sales")
    assert sales.count() == lakehouse.table("silver", "sales").count()
    for column in ("product_key", "customer_key", "data_region", "revenue"):
        assert sales.filter(f"{column} IS NULL").count() == 0, column
    assert sales.join(lakehouse.table("gold", "dim_date"), "date_key", "left_anti").count() == 0
