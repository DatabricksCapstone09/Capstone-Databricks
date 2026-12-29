"""Run the real pipeline files twice on a small sample. The result is the `lakehouse` fixture."""
import json
from types import SimpleNamespace

from local_pipeline import LocalPipeline

from maven_market.config import Names, load_config
from maven_market.jobs import load_mongo
from maven_market.jobs.setup import create_objects


def order(number, second, **changes):
    event = {"order_id": f"o{number}", "event_time": f"2026-12-23T05:38:{second:02d}+00:00",
             "transaction_date": "2026-12-23", "stock_date": "2026-12-20", "quantity": 3, **changes}
    return json.dumps(event)


def stock(second, kind, stock_after, **ids):
    return json.dumps({"event_id": f"{kind}{second}", "event_time": f"2026-12-23T05:38:{second:02d}+00:00",
                       "inventory_id": f"{ids['store_id']}-{ids['product_id']}", "event_type": kind,
                       "quantity_change": 0, "stock_after": stock_after, "reorder_point": 5, "max_stock": 20,
                       "stock_status": "LOW" if stock_after <= 5 else "OK", **ids})


def send(folder, topic, batch, offset, values):
    (folder / topic).mkdir(parents=True, exist_ok=True)
    lines = [json.dumps({"value": value, "topic": topic, "partition": 0, "offset": offset + i,
                         "timestamp": "2026-12-23T05:38:00Z"}) for i, value in enumerate(values)]
    (folder / topic / f"{batch}.json").write_text("\n".join(lines))


def build_lakehouse(spark, project, work):
    config = load_config(project / "config" / "pipeline_config.json")
    names = Names(config, "spark_catalog", "e2e_")
    create_objects(spark, names)
    customers, products = (json.loads((project / "fixtures" / "mongo" / f"{name}.json").read_text())
                           for name in ("customers", "products"))
    item = {"store_id": 6, "product_id": products[0]["product_id"]}
    sale = {**item, "customer_id": customers[0]["customer_id"]}

    def load_master():
        load_mongo.append_snapshot(spark, customers, names.bronze("customers"))
        load_mongo.append_snapshot(spark, products, names.bronze("products"))

    load_master()
    send(work, "orders", 1, 0, [order(1, 1, **sale), order(2, 2, **sale),
                                order(3, 3, **{**sale, "quantity": 0}), "not json"])
    send(work, "inventory", 1, 0, [stock(1, "SNAPSHOT", 12, **item), stock(1, "SALE", 9, **item),
                                   stock(2, "SALE", 6, **item)])
    conf = {"maven.config_path": str(project / "config" / "pipeline_config.json"), "maven.catalog": "spark_catalog",
            "maven.schema_prefix": "e2e_", "maven.storage_account": "account", "maven.secret_scope": "scope"}
    secrets = {"kafka-bootstrap-server": "host:9092", "kafka-api-key": "key", "kafka-api-secret": "secret"}
    pipeline = LocalPipeline(spark, project / "src/maven_market_etl/transformations", conf,
                             project / "fixtures/landing", work, work / "state", secrets)
    pipeline.run()
    first_dropped = dict(pipeline.dropped)

    customers[0]["member_card"] = "Golden" if customers[0]["member_card"] != "Golden" else "Silver"
    load_master()
    send(work, "orders", 2, 4, [order(4, 30, **sale)])
    send(work, "inventory", 2, 3, [stock(30, "SALE", 3, **item)])
    pipeline.run()
    return SimpleNamespace(names=names, config=config, customer=customers[0], customers=customers,
                           dropped=first_dropped, table=lambda layer, key: spark.read.table(names.table(layer, key)))
