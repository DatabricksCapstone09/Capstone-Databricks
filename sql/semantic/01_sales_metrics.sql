CREATE OR REPLACE VIEW {{semantic.sales_metrics}}
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: Sales KPIs. Price and cost come from the product master, the source has no price per sale.
source: {{gold.fact_sales}}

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
  - name: customer
    source: {{gold.dim_customer}}
    on: source.customer_key = customer.customer_key

dimensions:
  - name: sale_date
    expr: dates.date
  - name: sale_year
    expr: dates.year
  - name: sale_month
    expr: dates.month_start
  - name: sales_channel
    expr: source.sales_channel
  - name: data_region
    expr: source.data_region
  - name: store_name
    expr: store.store_name
  - name: store_type
    expr: store.store_type
  - name: store_city
    expr: store.store_city
  - name: store_country
    expr: store.store_country
  - name: sales_region
    expr: store.sales_region
  - name: product_brand
    expr: product.product_brand
  - name: product_name
    expr: product.product_name
  - name: member_card
    expr: customer.member_card

measures:
  - name: total_revenue
    expr: SUM(source.revenue)
  - name: total_cost
    expr: SUM(source.cost)
  - name: total_profit
    expr: SUM(source.profit)
  - name: profit_margin
    expr: SUM(source.profit) / SUM(source.revenue)
    comment: Profit divided by revenue
  - name: units_sold
    expr: SUM(source.quantity)
  - name: sale_lines
    expr: COUNT(1)
  - name: active_customers
    expr: COUNT(DISTINCT source.customer_key)
  - name: active_stores
    expr: COUNT(DISTINCT source.store_id)
$$;
