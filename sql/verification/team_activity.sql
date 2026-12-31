-- What each developer did in the workspace: deploys, queries, table changes, permission changes, logins.
-- The project's own log only knows the job runs. Databricks records everything else in system.access.audit.
-- An account admin must first give access to that table, see docs/setup_guide.md.

SELECT
  event_time,
  user_identity.email AS user_name,
  service_name,
  action_name,
  response.status_code AS status_code,
  request_params
FROM system.access.audit
WHERE event_date >= current_date() - INTERVAL 7 DAYS
  AND user_identity.email IN (SELECT DISTINCT user_name FROM maven_market_dev.audit.audit_logs)
ORDER BY event_time DESC
LIMIT 1000;
