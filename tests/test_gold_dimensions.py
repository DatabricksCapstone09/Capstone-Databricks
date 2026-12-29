from maven_market.transforms import gold_dimensions as gold


def test_dim_date_covers_source_and_live_dates_once(spark):
    calendar = spark.sql("SELECT DATE'1997-01-01' date")
    dim = gold.build_dim_date(spark, calendar, "1997-01-01", "1998-12-31")
    assert dim.count() == 730
    row = dim.filter("date_key = 19981231").first()
    assert (row.quarter, row.month_name, row.day_name) == (4, "December", "Thursday")


def test_unmapped_country_has_no_data_region(spark):
    frame = spark.sql("SELECT * FROM VALUES ('Mexico'), ('Japan'), ('Atlantis') AS t(country)")
    regions = frame.select(gold.data_region("country", {"Mexico": "NA", "Japan": "APAC"})).collect()
    assert [r.data_region for r in regions] == ["NA", "APAC", None]
