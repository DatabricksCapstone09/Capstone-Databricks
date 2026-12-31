# Lakeflow Designer workflow: store sales against target

Business question: which stores reached their sales target in each quarter of 1998, and how do they rank in their country?

An analyst answers it on the canvas, without code. The result feeds the Regional Sales dashboard.

## The external file

`store_targets.csv` comes from `local_scripts/generate_store_targets.py`. It has 288 rows: 24 stores and 12 months.

- `store_id`, `month_start`: which store and month
- `sales_target`: the revenue goal in USD
- `growth_goal_percent`: 8 for Supermarket, 5 for Deluxe, 10 for Gourmet, 4 for Mid-Size Grocery, 5 for Small Grocery
- `target_basis`: how the target was made

The targets are simulated, with a clear rule and no random numbers. A store with sales in 1997 must beat its own revenue of the same month by the growth goal. The 11 stores without sales in 1997 start from the average of their store type.

## Before you start

- The main job ran in your sandbox, so your Gold tables have data.
- Use your own schemas: `maven_market_dev.<your name>_gold` and `maven_market_dev.<your name>_semantic`.

## Build it on the canvas

1. In the sidebar, click New, then Visual data prep. Rename the file to `store_targets`. Choose Serverless.
2. Source `sales`: the table `agg_store_sales_monthly` in your Gold schema.
3. Source `stores`: the table `dim_store` in your Gold schema.
4. Source `targets`: drag `store_targets.csv` from your laptop onto the canvas. In the preview, check that `month_start` is a date.
5. Filter after `sales`: `month_start` from 1998-01-01 to 1998-12-31. Continue from the Included output.
6. Join the filter with `targets`. Join type Inner, on `store_id` and `month_start`.
7. Join that with `stores`. Join type Inner, on `store_id`. You need `store_type` from here.
8. Formula: a new column `quarter` with the expression `concat(year(month_start), '-Q', quarter(month_start))`.
9. Aggregate: group by `store_id`, `store_name`, `store_type`, `store_country`, `data_region` and `quarter`. Sum `revenue` as `revenue` and `sales_target` as `sales_target`.
10. Genie Code, the complex step. Select the aggregate and enter this prompt:

        Add three columns. achievement_percent is revenue divided by sales_target times 100, rounded to 1 decimal.
        target_status is 'Above target' when achievement_percent is 100 or more, 'Near target' from 95 up to 100,
        otherwise 'Below target'. country_rank is the rank of the store by achievement_percent, highest first,
        within the same store_country and quarter. Keep all existing columns.

11. Output: type Table, name `store_target_performance`, location your semantic schema, write mode Overwrite.
12. Click Run all.

After a join, a column can appear twice, for example `store_name`. Keep one of them. The table needs exactly these columns: store_id, store_name, store_type, store_country, data_region, quarter, revenue, sales_target, achievement_percent, target_status, country_rank.

If the output reports a different column type, run `DROP TABLE maven_market_dev.<your name>_semantic.store_target_performance` and run the workflow again. The setup task only created it empty.

## Check the result

    SELECT count(*) AS store_quarters,
           sum(revenue) AS revenue,
           sum(sales_target) AS sales_target,
           count_if(target_status = 'Above target') AS above,
           count_if(target_status = 'Near target') AS near,
           count_if(target_status = 'Below target') AS below
    FROM maven_market_dev.<your name>_semantic.store_target_performance;

Expected: 96 store quarters, revenue 1,199,308.31, target 1,191,500, and 50 above, 13 near and 33 below target.

## Parameters

The same file runs in dev, test and prod. So no catalog, schema or user folder is fixed on the canvas. In the left pane, open Parameters and create four of them. The values are only used when you run the canvas yourself; the job sends its own.

- `catalog`: maven_market_dev
- `gold_schema`: <your name>_gold
- `semantic_schema`: <your name>_semantic
- `targets_file`: the path that the `store_targets` source shows now, starting with file:/Workspace

Then hover over each field, click the curly brackets (Use a parameter) and enter the expression:

- Source `sales`, Table: `:catalog || '.' || :gold_schema || '.agg_store_sales_monthly'`
- Source `stores`, Table: `:catalog || '.' || :gold_schema || '.dim_store'`
- Source `store_targets`, File path: `:targets_file`
- Output, Catalog: `:catalog`. Output, Schema: `:semantic_schema`

Click Run all and check the result again.

## Save the evidence

1. Screenshots: the full canvas, the Genie Code prompt with its result, the output table.
2. Export the file: menu with three dots, File, Export. Save it as `src/designer/store_targets.designer.ipynb`, next to `store_targets.csv`, and commit it. The task `store_targets` of the main job runs it.
