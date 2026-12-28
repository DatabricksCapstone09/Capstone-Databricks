"""Bronze: live orders and stock events from Confluent Kafka.

The pipeline stores the stream checkpoints itself, so each message is read once.
"""
from pyspark import pipelines as dp

from maven_market.config import pipeline_settings
from maven_market.transforms.bronze import parse_kafka_messages

config, names = pipeline_settings(spark)
kafka = config["kafka"]


def connection_options():
    """Credentials come from the Key Vault-backed secret scope at run time."""

    def secret(name):
        return dbutils.secrets.get(spark.conf.get("maven.secret_scope"), kafka["secret_keys"][name])

    login = (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{secret("api_key")}" password="{secret("api_secret")}";'
    )
    return {
        "kafka.bootstrap.servers": secret("bootstrap"),
        "kafka.sasl.jaas.config": login,
        **kafka["options"],
    }


def define_table(topic):
    @dp.table(name=names.bronze(topic["table"]), comment=f"Raw events from the Kafka topic {topic['topic']}")
    def kafka_table():
        messages = (
            spark.readStream.format("kafka").options(**connection_options()).option("subscribe", topic["topic"]).load()
        )
        return parse_kafka_messages(messages, topic["schema"])


for item in kafka["topics"].values():
    define_table(item)
