-- =====================================================================
-- Projet DORA - Hive : base ${hivevar:db} (dora_projet par défaut), tables EXTERNES sur le datalake
-- Lancement : beeline -u <url> --hivevar base=/user/hadoop/datalake --hivevar db=dora_projet -f 01_creer_tables.sql
-- db : nom de la base. Sur le cluster PARTAGÉ, une base par étudiant (ex. dora_yattassaye_mohamed),
-- sinon deux étudiants écraseraient mutuellement leurs définitions de tables.
--
-- EXTERNAL partout : les fichiers appartiennent au pipeline (raw = source,
-- processed/audit = Spark). DROP TABLE ne supprime que la définition.
-- Le script est relançable : DROP puis CREATE.
-- =====================================================================
CREATE DATABASE IF NOT EXISTS ${hivevar:db}
COMMENT 'Projet DORA : logs applicatifs, referentiels, resultats Spark, audit';
USE ${hivevar:db};

-- ---------------------------------------------------------------- RAW
-- Schema-on-read sur le CSV d'origine. Les horodatages restent en STRING
-- (format 2026-01-15T23:07:09 : le T n'est pas lu par le type TIMESTAMP Hive).
-- Partitions = dossiers year=/month=/day= existants (MSCK REPAIR).
DROP TABLE IF EXISTS raw_application_logs;
CREATE EXTERNAL TABLE raw_application_logs (
  event_id STRING, event_ts STRING, event_date STRING, event_hour INT,
  app_id STRING, team_id STRING, service_name STRING, environment STRING,
  region STRING, endpoint STRING, event_type STRING, severity STRING,
  status_code INT, response_time_ms INT, bytes_in INT, bytes_out INT,
  request_id STRING, trace_id STRING, session_id STRING, user_type STRING,
  channel STRING, dependency STRING, deployment_id STRING, build_version STRING,
  host STRING, pod_name STRING, retry_count INT, error_code STRING,
  is_sla_breach STRING, message STRING)
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count'='1');
MSCK REPAIR TABLE raw_application_logs;

-- ---------------------------------------------------------------- REFERENCE
DROP TABLE IF EXISTS ref_applications;
CREATE EXTERNAL TABLE ref_applications (
  app_id STRING, app_name STRING, team_id STRING, criticality STRING,
  runtime STRING, tier STRING, primary_region STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/applications'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_teams;
CREATE EXTERNAL TABLE ref_teams (
  team_id STRING, team_name STRING, domain STRING, location STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/teams'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_team_budgets;
CREATE EXTERNAL TABLE ref_team_budgets (
  team_id STRING, budget_year INT, currency STRING, annual_budget BIGINT,
  cloud_budget BIGINT, run_budget BIGINT, compliance_budget BIGINT,
  run_budget_ratio DOUBLE, budget_domain STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_services;
CREATE EXTERNAL TABLE ref_services (
  service_name STRING, app_id STRING, endpoint STRING, audience STRING,
  criticality STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/services'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_sla_contracts;
CREATE EXTERNAL TABLE ref_sla_contracts (
  app_id STRING, sla_ms INT, availability_target DOUBLE, rto_minutes INT,
  rpo_minutes INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_deployments;
CREATE EXTERNAL TABLE ref_deployments (
  deployment_id STRING, app_id STRING, build_version STRING,
  deployed_at STRING, strategy STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/deployments'
TBLPROPERTIES ('skip.header.line.count'='1');

-- ---------------------------------------------------------------- PROCESSED (Parquet)
-- Les colonnes sont lues PAR NOM dans les fichiers Parquet : l'ordre importe peu,
-- les types doivent correspondre à ceux écrits par Spark.
DROP TABLE IF EXISTS events_enriched;
CREATE EXTERNAL TABLE events_enriched (
  event_id STRING, event_ts TIMESTAMP, event_hour INT, event_month STRING,
  app_id STRING, app_name STRING, criticality STRING, tier STRING,
  team_id STRING, team_name STRING, team_domain STRING,
  service_name STRING, endpoint STRING, audience STRING, service_criticality STRING,
  environment STRING, region STRING, primary_region STRING,
  event_type STRING, severity STRING, status_code INT, status_family STRING,
  is_server_error BOOLEAN, is_client_error BOOLEAN, error_code STRING,
  response_time_ms INT, sla_ms_applied INT, sla_breach BOOLEAN,
  is_sla_breach_log BOOLEAN, availability_target DOUBLE,
  active_deployment_id STRING, active_build_version STRING,
  active_deployment_strategy STRING, deployment_id_log STRING, build_version_log STRING,
  bytes_in INT, bytes_out INT, retry_count INT,
  request_id STRING, trace_id STRING, session_id STRING, user_type STRING,
  channel STRING, dependency STRING, host STRING, pod_name STRING, message STRING,
  flag_missing_error_code BOOLEAN, flag_error_code_mismatch BOOLEAN,
  flag_deployment_after_event BOOLEAN, flag_deployment_unknown BOOLEAN,
  flag_sla_mismatch BOOLEAN, flag_team_mismatch BOOLEAN,
  flag_service_unknown BOOLEAN, flag_region_mismatch BOOLEAN,
  run_id STRING)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/events_enriched';
MSCK REPAIR TABLE events_enriched;

DROP TABLE IF EXISTS app_daily_metrics;
CREATE EXTERNAL TABLE app_daily_metrics (
  event_date DATE, app_id STRING, app_name STRING, team_id STRING,
  team_name STRING, criticality STRING, environment STRING, sla_ms_applied INT,
  events BIGINT, server_errors BIGINT, client_errors BIGINT, sla_breaches BIGINT,
  avg_response_ms DOUBLE, p95_response_ms INT, max_response_ms INT,
  active_deployment_id STRING,
  error_rate_5xx DOUBLE, error_rate_4xx DOUBLE, sla_breach_rate DOUBLE)
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/app_daily_metrics';
MSCK REPAIR TABLE app_daily_metrics;

DROP TABLE IF EXISTS incidents;
CREATE EXTERNAL TABLE incidents (
  incident_id STRING, app_id STRING, app_name STRING, team_id STRING,
  criticality STRING, severity STRING, event_date DATE, event_month STRING,
  rule STRING, rule_label STRING, observed_rate DOUBLE, threshold DOUBLE,
  events BIGINT, server_errors BIGINT, sla_breaches BIGINT,
  active_deployment_id STRING, run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/incidents';

DROP TABLE IF EXISTS team_monthly_metrics;
CREATE EXTERNAL TABLE team_monthly_metrics (
  team_id STRING, event_month STRING, team_name STRING, applications BIGINT,
  events BIGINT, server_errors BIGINT, sla_breaches BIGINT, avg_response_ms DOUBLE,
  error_rate_5xx DOUBLE, sla_breach_rate DOUBLE, incidents BIGINT,
  incidents_critiques BIGINT, budget_year INT, currency STRING,
  annual_budget BIGINT, run_budget BIGINT, run_budget_ratio DOUBLE)
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/team_monthly_metrics';

DROP TABLE IF EXISTS app_status;
CREATE EXTERNAL TABLE app_status (
  app_id STRING, last_date DATE, app_name STRING, team_id STRING,
  criticality STRING, last_event_ts TIMESTAMP, last_status_code INT,
  last_response_ms INT, active_deployment_id STRING, active_build_version STRING,
  last_day_error_rate_5xx DOUBLE, last_day_sla_breach_rate DOUBLE,
  incidents_total BIGINT, last_incident_date DATE, status STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/app_status';

-- ---------------------------------------------------------------- AUDIT
DROP TABLE IF EXISTS audit_rejected_events;
CREATE EXTERNAL TABLE audit_rejected_events (
  event_id STRING, event_ts STRING, event_date STRING, event_hour STRING,
  app_id STRING, team_id STRING, service_name STRING, environment STRING,
  region STRING, endpoint STRING, event_type STRING, severity STRING,
  status_code STRING, response_time_ms STRING, bytes_in STRING, bytes_out STRING,
  request_id STRING, trace_id STRING, session_id STRING, user_type STRING,
  channel STRING, dependency STRING, deployment_id STRING, build_version STRING,
  host STRING, pod_name STRING, retry_count STRING, error_code STRING,
  is_sla_breach STRING, message STRING,
  source_file STRING, rejection_reason STRING, event_date_dossier STRING)
PARTITIONED BY (run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/audit/rejected_events';
MSCK REPAIR TABLE audit_rejected_events;

DROP TABLE IF EXISTS audit_run_summary;
CREATE EXTERNAL TABLE audit_run_summary (
  statut STRING, process_date STRING, base_path STRING, spark_version STRING,
  yarn_application_id STRING, dates_traitees BIGINT, lignes_lues BIGINT,
  lignes_valides BIGINT, lignes_rejetees BIGINT, lignes_ecrites_events_enriched BIGINT,
  controle_lues_egal_valides_plus_rejetees BOOLEAN, controle_ecrites_egal_valides BOOLEAN,
  seuil_5xx DOUBLE, seuil_sla DOUBLE, volume_min BIGINT, duree_s DOUBLE)
PARTITIONED BY (run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/audit/run_summary';
MSCK REPAIR TABLE audit_run_summary;

DROP TABLE IF EXISTS audit_quality_checks;
CREATE EXTERNAL TABLE audit_quality_checks (
  check_type STRING, check_name STRING, value BIGINT, pct DOUBLE)
PARTITIONED BY (run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/audit/quality_checks';
MSCK REPAIR TABLE audit_quality_checks;

SHOW TABLES;
