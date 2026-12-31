import json

from maven_market.transforms import bronze

KAFKA = "value binary, topic string, partition int, offset bigint, timestamp timestamp"


def test_kafka_message_that_is_not_json_is_kept(spark):
    raw = spark.createDataFrame(
        [(json.dumps({"order_id": "a", "quantity": 4}).encode(), "orders", 0, 5, None),
         (b"not json", "orders", 0, 6, None)], KAFKA)
    rows = {r._kafka_offset: r for r in bronze.parse_kafka_messages(raw, "order_id STRING, quantity INT").collect()}
    assert (rows[5].order_id, rows[5].quantity) == ("a", 4)
    assert rows[6].order_id is None and rows[6]._raw_value == "not json"
