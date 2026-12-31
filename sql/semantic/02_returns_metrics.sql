CREATE OR REPLACE VIEW {{semantic.returns_metrics}}
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: Return KPIs
source: {{gold.fact_returns}}

joins:
  - name: dates
    source: {{gold.dim_date}}
    on: source.date_key = dates.date_key
  - name: store
    source: {{gold.dim_store}}
    on: source.store_id = store.store_id
  - name: product
    source: {{gold.dim_product}}
    on: source.product_key = product.product_key

dimensions:
  - name: return_date
    expr: dates.date
  - name: return_year
    expr: dates.year
  - name: return_month
    expr: dates.month_start
  - name: data_region
    expr: source.data_region
  - name: store_name
    expr: store.store_name
  - name: store_country
    expr: store.store_country
  - name: product_brand
    expr: product.product_brand

measures:
  - name: units_returned
    expr: SUM(source.quantity_returned)
  - name: return_value
    expr: SUM(source.return_value)
$$;
