import pytest

from maven_market.jobs.load_mongo import append_snapshot, to_rows


def test_documents_become_text_rows_with_real_nulls():
    columns, rows = to_rows([{"id": 1, "name": "a"}, {"id": 2, "name": None}, {"id": 3}])
    assert columns == ["id", "name"]
    assert rows == [("1", "a"), ("2", None), ("3", None)]


def test_an_empty_collection_stops_the_job():
    with pytest.raises(ValueError):
        append_snapshot(None, [], "bronze.customers_raw")
