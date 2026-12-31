# Maven Market lakehouse

Retail analytics on Azure Databricks. One pipeline builds Bronze, Silver and Gold, metric views form the platinum layer, and four dashboards read from it. Everything is deployed with a Declarative Automation Bundle.

    ADLS landing (CSV) ---- Auto Loader ----+
    MongoDB (customers, products) -- job ---+--> Bronze --> Silver --> Gold --> Semantic (platinum) --> Dashboards
    Kafka (orders, inventory) -- stream ----+                 |
                                                              +--> kafka_quarantine (rejected messages)
    Every job step writes to audit.audit_logs, one central table for all developers

## Folders

- `databricks.yml`, `resources/`: bundle, pipeline, jobs, dashboards
- `config/`: tables, paths, topics, quality rules, tags, groups and the user to region mapping
- `src/maven_market/`: shared package (transforms, logging, job tasks)
- `src/maven_market_etl/transformations/`: the pipeline files
- `src/dashboards/`: the four dashboards
- `sql/`: metric views, health views, ABAC policies, ABAC proof script
- `governance/`: cluster policy JSON
- `local_scripts/`: run on your laptop (Kafka producer, MongoDB loader, data generators)
- `tests/`, `fixtures/`: run the whole pipeline without Databricks
- `docs/`: setup guide, POC guides, architecture, Well-Architected rationale, requirements map

## Environments

- `dev`: your personal sandbox. You deploy it yourself. Tables are in `maven_market_dev.<your name>_bronze`, `_silver` and so on.
- `test`: shared by the team. GitHub Actions deploys it after a merge to the `dev` branch. Tables are in `maven_market_test.bronze` and so on.
- `prod`: GitHub Actions deploys it after a merge to the `main` branch. Tables are in `maven_market_uc.bronze` and so on.

## First run

1. Do the one-time steps in `docs/setup_guide.md` (catalogs, landing folders, secrets, groups, service principal).
2. Install the tools and check the code:

        uv sync
        uv run flake8
        uv run pytest

   The tests need Java 17. On Windows, let GitHub Actions run them.

3. Load the sources from `local_scripts/` (see "Laptop scripts").
4. Deploy and run in your sandbox:

        databricks auth login --host https://adb-7405608232788824.4.azuredatabricks.net
        databricks bundle validate -t dev
        databricks bundle deploy -t dev
        databricks bundle run maven_market_job -t dev

5. As a workspace admin, when the groups exist, apply tags, policies, grants and the cluster policy:

        databricks bundle run maven_market_governance -t dev

6. Prove the security with `sql/verification/abac_checks.sql`.

To read only new data later, run the pipeline alone: `databricks bundle run maven_market_etl -t dev`.

## How the team works

One branch per feature, a pull request to `dev` with one review, then a release pull request from `dev` to `main`. Nobody pushes to `dev` or `main` directly.

## Laptop scripts

Put the extracted `Data` folder in `local_scripts/`, rename `env.example` to `.env` and fill it in. Then, inside `local_scripts/`:

    pip install -r requirements.txt
    python generate_inventory.py            # opening stock for the producer (simulated)
    python generate_store_targets.py        # targets for Lakeflow Designer (simulated)
    python load_master_to_mongo.py          # customers and products
    python kafka_producer.py --max-orders 200

To show history (SCD Type 2), run `python simulate_customer_changes.py` and then the job again. 25 customers get a second version.

The producer sends the full opening stock each time it starts. Add `--skip-opening-stock` to continue without it. Stop it when you are done, because it uses Confluent credit.

## Expected row counts after the first run

- Bronze: transactions 269,720, returns 7,087, stores 24, regions 109, calendar 730, customers 10,281, products 1,560
- Silver sales: 269,720 historical rows plus the live orders
- Gold: dim_customer 10,281, dim_product 1,560, dim_store 24, dim_date 12,418, fact_returns 7,087, fact_inventory 37,440
- Historical revenue: 1,764,546.44

## Good to know

- The source has no price per sale. Revenue uses today's price from the product master, also for 1997 and 1998.
- Facts link to the current version of a customer or product. The older versions stay in the dimensions.
- 1998 revenue is 112% above 1997 mostly because the store count grew from 13 to 24. Stores open in both years grew 8.4%.
- Times from Kafka are in UTC.
- All stores are in the USA, Canada and Mexico, so every row has data_region NA.
