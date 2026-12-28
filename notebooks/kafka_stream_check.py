# Databricks notebook source
# MAGIC %md
# MAGIC # Kafka stream check
# MAGIC Reads the `orders` and `inventory` topics from Confluent Cloud and checks the messages.
# MAGIC Credentials come from a Key Vault-backed secret scope, never from this code.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

SCOPE = "maven-kv"  # your secret scope name
TOPICS = {"orders": "orders", "inventory": "inventory"}

bootstrap = dbutils.secrets.get(SCOPE, "kafka-bootstrap-server")
api_key = dbutils.secrets.get(SCOPE, "kafka-api-key")
api_secret = dbutils.secrets.get(SCOPE, "kafka-api-secret")

kafka_options = {
    "kafka.bootstrap.servers": bootstrap,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{api_key}" password="{api_secret}";'
    ),
}

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("event_time", StringType()),
    StructField("transaction_date", StringType()),
    StructField("stock_date", StringType()),
    StructField("product_id", IntegerType()),
    StructField("customer_id", IntegerType()),
    StructField("store_id", IntegerType()),
    StructField("quantity", IntegerType()),
])

INVENTORY_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", StringType()),
    StructField("order_id", StringType()),
    StructField("inventory_id", StringType()),
    StructField("store_id", IntegerType()),
    StructField("product_id", IntegerType()),
    StructField("event_type", StringType()),
    StructField("quantity_change", IntegerType()),
    StructField("stock_after", IntegerType()),
    StructField("reorder_point", IntegerType()),
    StructField("max_stock", IntegerType()),
    StructField("stock_status", StringType()),
])


def parse(raw, schema):
    """Kafka gives bytes; turn the value into columns using the schema."""
    return (
        raw.select(
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_time"),
            F.col("key").cast("string").alias("key"),
            F.from_json(F.col("value").cast("string"), schema).alias("e"),
        )
        .withColumn("_unparsed", F.col("e").isNull())
        .select("partition", "offset", "kafka_time", "key", "_unparsed", "e.*")
    )


def read_batch(topic, schema):
    raw = (
        spark.read.format("kafka")
        .options(**kafka_options)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    return parse(raw, schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Orders topic

# COMMAND ----------

orders = read_batch(TOPICS["orders"], ORDERS_SCHEMA).cache()

print("Total messages:", orders.count())
print("Could not be parsed:", orders.filter("_unparsed").count())
print("Quantity 0 or less (deliberate bad records):", orders.filter("quantity <= 0").count())

display(orders.orderBy(F.col("offset").desc()).limit(10))
display(orders.groupBy("partition").agg(F.count("*").alias("messages"), F.max("offset").alias("last_offset")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inventory topic

# COMMAND ----------

inventory = read_batch(TOPICS["inventory"], INVENTORY_SCHEMA).cache()

print("Total messages:", inventory.count())
print("Could not be parsed:", inventory.filter("_unparsed").count())
print("Negative stock_after (should be 0):", inventory.filter("stock_after < 0").count())

display(inventory.orderBy(F.col("offset").desc()).limit(10))
display(inventory.groupBy("event_type", "stock_status").count().orderBy("event_type", "stock_status"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Do orders and stock updates match?

# COMMAND ----------

sales_without_order = (
    inventory.filter("event_type = 'SALE'")
    .join(orders.select("order_id"), "order_id", "left_anti")
    .count()
)
print("SALE events with no matching order (should be 0, or a few if the topics were read at different moments):", sales_without_order)

display(
    orders.groupBy(F.date_trunc("minute", F.to_timestamp("event_time")).alias("minute"))
    .count()
    .orderBy("minute")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Live view (optional)
# MAGIC Start `kafka_producer.py`, then run this cell. New orders appear as they arrive. Cancel the cell when done.

# COMMAND ----------

live = parse(
    spark.readStream.format("kafka")
    .options(**kafka_options)
    .option("subscribe", TOPICS["orders"])
    .option("startingOffsets", "latest")
    .load(),
    ORDERS_SCHEMA,
)
display(live)
