from maven_market.transforms import silver_dimensions as silver


def test_blank_product_flags_mean_no(spark):
    raw = spark.sql("SELECT '1' product_id, 'b' product_brand, 'n' product_name, '9' product_sku, "
                    "'2.85' product_retail_price, '0.94' product_cost, '8.39' product_weight, '1' recyclable, "
                    "CAST(NULL AS STRING) low_fat, current_timestamp() _ingested_at")
    row = silver.clean_products(raw).first()
    assert row.recyclable is True and row.low_fat is False


def test_a_store_that_arrives_twice_is_kept_once(spark):
    raw = spark.sql("SELECT '1' store_id, '28' region_id, 't' store_type, 'Store 1' store_name, "
                    "'a' store_street_address, 'c' store_city, 's' store_state, 'Mexico' store_country, "
                    "'p' store_phone, '1/9/1982' first_opened_date, '12/5/1990' last_remodel_date, "
                    "'23593' total_sqft, '17475' grocery_sqft")
    rows = silver.clean_stores(raw.union(raw), "M/d/yyyy").collect()
    assert len(rows) == 1 and (rows[0].store_id, rows[0].total_sqft) == (1, 23593)
