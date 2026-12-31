# POC guides

Each guide lists what to run and what to capture. Fill in the results from your own runs. POC 1 and POC 5 are in `setup_guide.md`.

## POC 2: bundle deployment

1. Show `databricks.yml`: one bundle, targets dev, test and prod, variables for catalog, prefix, storage account and secret scope.
2. Run and capture the output of:

        databricks bundle validate -t dev
        databricks bundle deploy -t dev
        databricks bundle summary -t dev
        databricks bundle run maven_market_job -t dev

3. Repeat validate with `-t test` and `-t prod`. The personal prefix disappears, test uses the catalog maven_market_test and prod uses maven_market_uc.
4. Show a pull request with the test job, the job deploy-test after a merge to dev and the job deploy-prod after a merge to main.

## POC 3: ABAC with governed tags

1. Run `databricks bundle run maven_market_governance -t prod` as a workspace admin.
2. Show the governed tags and the policies in Catalog Explorer.
3. Run `sql/verification/abac_checks.sql` as an admin and as a regional manager, and put the results side by side.
4. How it works: the mask policy looks for the tag `classification = PII`, not for column names. The row filter compares the `data_region` value with `audit.user_region_mapping`.
5. Limit to mention: Unity Catalog cannot reject CREATE TABLE because of a missing tag. Instead, an untagged Gold table returns no rows to normal users, and the task `apply_tags` fails the job.

## POC 4: Kafka ingestion

1. Connection: SASL_SSL with the PLAIN mechanism and a JAAS login built from four Key Vault secrets (`bronze_kafka.py`).
2. Schema enforcement: a fixed schema per topic in the config. A message that does not match is kept in Bronze and lands in `kafka_quarantine`.
3. Checkpoints: the pipeline stores them itself. Proof: run the pipeline twice without new messages and show that the row count of `orders_raw` does not change.
4. Key rotation: create a new Confluent API key, update the two Key Vault secrets, run the pipeline again, then delete the old key. No code changes.
5. Validation: run `notebooks/kafka_stream_check.py` and compare the count of valid orders with Silver:

        SELECT count(*) FROM maven_market_uc.silver.sales WHERE sales_channel = 'live';
        SELECT topic, failed_rules, count(*) FROM maven_market_uc.silver.kafka_quarantine GROUP BY ALL;

## POC 6: tests and benchmarks

1. Unit tests: the output of `uv run pytest -v`. The suite runs the real pipeline files on a sample.
2. Pipeline duration and rows per run: `SELECT * FROM maven_market_uc.audit.v_pipeline_runs`.
3. Batch speed: rows and duration of the first run, when all 269,720 transactions load.
4. Stream latency, from the order to Bronze:

        SELECT percentile(unix_timestamp(_ingested_at) - unix_timestamp(to_timestamp(event_time)), array(0.5, 0.95)) AS seconds
        FROM maven_market_uc.bronze.orders_raw;

   In triggered mode this includes the wait until the next run. Measure it with the producer and the pipeline running together.
5. High load: raise `orders_per_second` in `local_scripts/config.json`, run the producer for a few minutes and compare durations.
6. Start-up time: the gap between the states CREATED and RUNNING in `audit.pipeline_metrics`.
