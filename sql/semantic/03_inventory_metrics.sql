CREATE OR REPLACE VIEW {{semantic.inventory_metrics}}
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: Current stock KPIs. Stock levels are simulated by the Kafka producer.
source: {{gold.fact_inventory}}

joins:
  - name: store
    source: {{gold.dim_store}}
    on: source.store_id = store.store_id
  - name: product
    source: {{gold.dim_product}}
    on: source.product_key = product.product_key

dimensions:
  - name: data_region
    expr: source.data_region
  - name: store_name
    expr: store.store_name
  - name: store_country
    expr: store.store_country
  - name: product_brand
    expr: product.product_brand
  - name: product_name
    expr: product.product_name
  - name: stock_status
    expr: source.stock_status

measures:
  - name: items
    expr: COUNT(1)
  - name: stock_on_hand
    expr: SUM(source.stock_on_hand)
  - name: stock_value
    expr: SUM(source.stock_value)
  - name: low_stock_items
    expr: COUNT(1) FILTER (WHERE source.stock_status = 'LOW')
  - name: out_of_stock_items
    expr: COUNT(1) FILTER (WHERE source.stock_status = 'OUT_OF_STOCK')
$$;
