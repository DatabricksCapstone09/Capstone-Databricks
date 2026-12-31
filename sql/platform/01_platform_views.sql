-- Views for the Platform Health dashboard. They read the central log, so they show every developer.

CREATE OR REPLACE VIEW {{audit.v_pipeline_runs}}
COMMENT 'One row per pipeline update'
AS SELECT
  user_name,
  update_id,
  min(event_time) AS started_at,
  max(event_time) AS ended_at,
  round((unix_millis(max(event_time)) - unix_millis(min(event_time))) / 60000, 2) AS duration_minutes,
  max_by(status, event_time) FILTER (WHERE event_type = 'update_progress') AS status,
  coalesce(sum(output_rows), 0) AS output_rows,
  coalesce(sum(dropped_records), 0) AS dropped_records,
  count(error) AS errors
FROM {{audit.pipeline_metrics}}
GROUP BY user_name, update_id;

CREATE OR REPLACE VIEW {{audit.v_dropped_records}}
COMMENT 'Records dropped by the quality rules, per table and day'
AS SELECT
  user_name,
  to_date(event_time) AS event_date,
  dataset,
  sum(output_rows) AS output_rows,
  sum(dropped_records) AS dropped_records
FROM {{audit.pipeline_metrics}}
WHERE event_type = 'flow_progress' AND dropped_records IS NOT NULL
GROUP BY user_name, to_date(event_time), dataset;

CREATE OR REPLACE VIEW {{audit.v_log_errors}}
COMMENT 'Errors from the custom logs and from the pipeline'
AS SELECT user_name, started_at AS error_time, 'job' AS origin, job_name AS name, stage AS detail, message
FROM {{audit.audit_logs}}
WHERE status = 'FAILED'
UNION ALL
SELECT user_name, event_time, 'pipeline', coalesce(dataset, 'update'), event_type, message
FROM {{audit.pipeline_metrics}}
WHERE error IS NOT NULL;

CREATE OR REPLACE VIEW {{audit.v_job_stages}}
COMMENT 'Every step of every job run, with the person who ran it'
AS SELECT user_name, started_at, run_id, job_name, stage, status, duration_seconds, records_processed, message
FROM {{audit.audit_logs}};
