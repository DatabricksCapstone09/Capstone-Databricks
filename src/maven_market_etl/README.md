# maven_market_etl

One pipeline builds Bronze, Silver and Gold. The files in `transformations/` only declare tables.
The logic is in `src/maven_market/transforms/`, and every name, path and rule comes from `config/pipeline_config.json`.

- `bronze_batch.py`: CSV folders from ADLS (Auto Loader)
- `bronze_kafka.py`: orders and inventory topics
- `silver_dimensions.py`: customers and products with history, stores, regions, calendar
- `silver_facts.py`: sales, returns, stock, quarantine
- `gold_dimensions.py`, `gold_facts.py`: star schema and aggregates

MongoDB data arrives through the job task `load_mongo`, because pipelines cannot use the MongoDB Spark connector.
