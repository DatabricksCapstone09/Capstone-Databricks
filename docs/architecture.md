# Architecture

## Data flow

```mermaid
flowchart LR
  CSV[ADLS landing CSV] -->|Auto Loader| B[(Bronze)]
  M[MongoDB Atlas] -->|load_mongo task| B
  P[kafka_producer.py] --> K[Confluent Kafka] -->|readStream| B
  B --> S[(Silver)]
  B -->|rejected messages| Q[(kafka_quarantine)]
  S --> G[(Gold star schema)]
  G --> X[Semantic metric views]
  X --> D[Dashboards]
  G --> L[Lakeflow Designer]
```

## DevOps flow

```mermaid
flowchart LR
  F[feature branch] -->|pull request| CI[flake8 and pytest]
  CI -->|merge| D[dev branch] --> T[bundle deploy -t test]
  D -->|release pull request| M[main branch] --> P[bundle deploy -t prod]
```

## Telemetry flow

```mermaid
flowchart LR
  T[Job tasks] -->|custom logger| A[(audit.audit_logs)]
  P[Pipeline] --> E[(audit.pipeline_event_log)] -->|collect_metrics| PM[(audit.pipeline_metrics)]
  A --> H[Platform Health]
  PM --> H
```

## Governance

```mermaid
flowchart LR
  C[config: tags and groups] --> GT[Governed tags] --> TC[Tagged tables and columns]
  TC --> CM[Mask policy: classification = PII]
  TC --> RF[Row filter: data_region]
  TC --> SR[Gold tag rule]
  U[audit.user_region_mapping] --> RF
  CM --> R[Query result per user]
  RF --> R
  SR --> R
```

## Tables

Bronze (raw text, append-only, with ingestion time, source and file name)

- From ADLS: transactions_raw, returns_raw, stores_raw, regions_raw, calendar_raw
- From MongoDB: customers_raw, products_raw
- From Kafka: orders_raw, inventory_events_raw

Silver

- customers, products: SCD Type 2 (`__START_AT`, `__END_AT`)
- stores, regions, calendar, returns
- sales: order_id, transaction_ts, transaction_date, stock_date, store_id, product_id, customer_id, quantity, unit_price, unit_cost, revenue, cost, sales_channel
- inventory_events, inventory_current (latest stock per store and product)
- kafka_quarantine: rejected messages with the names of the broken rules

Gold

- dim_date, dim_store, dim_customer, dim_product
- fact_sales: date_key, store_id, product_key, customer_key, quantity, revenue, cost, profit, sales_channel, data_region
- fact_returns, fact_inventory
- agg_orders_per_minute, agg_store_sales_monthly

Semantic

- Metric views: sales_metrics, returns_metrics, inventory_metrics
- Views: orders_per_minute, inventory_alerts

Audit

- Central, shared by all developers: audit_logs, pipeline_metrics
- pipeline_event_log, user_region_mapping
- Views: v_pipeline_runs, v_dropped_records, v_log_errors, v_job_stages

## Decisions

- MongoDB is read by a job task, because pipelines cannot use the MongoDB Spark connector.
- Orders carry no price, like the historical files. Silver adds it from the product master.
- The pipeline runs triggered, not continuous, to control cost. For a live demo, switch the pipeline mode to Continuous in the pipeline settings and back afterwards.
- The semantic schema is an addition to the four schemas in the brief.
