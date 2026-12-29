-- Plain views for the Real-Time Ops dashboard

CREATE OR REPLACE VIEW {{semantic.orders_per_minute}}
COMMENT 'Live orders per minute'
AS SELECT minute, orders, units, revenue
FROM {{gold.agg_orders_per_minute}};

CREATE OR REPLACE VIEW {{semantic.inventory_alerts}}
COMMENT 'Items at or below their reorder point'
AS SELECT
  s.store_name,
  s.store_country,
  p.product_name,
  p.product_brand,
  i.stock_status,
  i.stock_on_hand,
  i.reorder_point,
  i.max_stock - i.stock_on_hand AS reorder_quantity,
  i.last_event_time,
  i.data_region
FROM {{gold.fact_inventory}} AS i
JOIN {{gold.dim_store}} AS s ON i.store_id = s.store_id
JOIN {{gold.dim_product}} AS p ON i.product_key = p.product_key
WHERE i.stock_on_hand <= i.reorder_point;
