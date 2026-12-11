-- =====================================================================
-- Projet DORA - requêtes Hive demandées + démonstration des partitions
-- Lancement : beeline -u <url> --hivevar base=/user/hadoop/datalake --hivevar db=dora_projet -f 02_requetes.sql
-- =====================================================================
USE ${hivevar:db};
-- TP06 : avec CombineHiveInputFormat, l'en-tête CSV peut être relu au milieu
-- des données (plusieurs fichiers combinés). On force un fichier par split.
SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;
-- Jointures : pas de conversion automatique en "map join". Hive construirait la
-- table de hachage du petit côté dans une tâche locale (MapredLocalTask), qui
-- échoue sur le Docker (mémoire). Jointure classique : plus lente, mais fiable.
SET hive.auto.convert.join=false;

-- ---------------------------------------------------------------------
-- Q0. Les partitions Hive correspondent aux dossiers HDFS
-- ---------------------------------------------------------------------
SHOW PARTITIONS events_enriched;                     -- 90 lignes = 90 dossiers event_date=
DESCRIBE FORMATTED events_enriched PARTITION (event_date='2026-01-15');   -- voir "Location"
SELECT COUNT(*) AS partitions_raw FROM (SELECT DISTINCT year, month, day FROM raw_application_logs) t;

-- ---------------------------------------------------------------------
-- Q1. Volume d'événements par jour (brut et traité, doivent être égaux)
-- ---------------------------------------------------------------------
SELECT concat(year, '-', month, '-', day) AS jour, COUNT(*) AS evenements_bruts
FROM raw_application_logs
GROUP BY year, month, day
ORDER BY jour
LIMIT 10;

SELECT event_date, COUNT(*) AS evenements,
       SUM(CASE WHEN environment = 'prod' THEN 1 ELSE 0 END) AS prod,
       SUM(CASE WHEN is_server_error THEN 1 ELSE 0 END) AS erreurs_5xx
FROM events_enriched
GROUP BY event_date
ORDER BY event_date
LIMIT 10;

-- ---------------------------------------------------------------------
-- Q2. Applications les plus en erreur (prod, 5xx = responsabilité de l'application)
-- ---------------------------------------------------------------------
SELECT app_id, criticality,
       SUM(events) AS evenements,
       SUM(server_errors) AS erreurs_5xx,
       ROUND(100 * SUM(server_errors) / SUM(events), 2) AS pct_5xx,
       ROUND(100 * SUM(client_errors) / SUM(events), 2) AS pct_4xx
FROM app_daily_metrics
WHERE environment = 'prod'
GROUP BY app_id, criticality
ORDER BY pct_5xx DESC;

-- ---------------------------------------------------------------------
-- Q3. Dépassements de SLA par application, face au contrat
-- ---------------------------------------------------------------------
SELECT m.app_id, c.sla_ms, c.availability_target,
       SUM(m.sla_breaches) AS depassements,
       ROUND(100 * SUM(m.sla_breaches) / SUM(m.events), 2) AS pct_depassement,
       ROUND(SUM(m.avg_response_ms * m.events) / SUM(m.events), 1) AS temps_moyen_ms,
       MAX(m.p95_response_ms) AS pire_p95_jour_ms
FROM app_daily_metrics m
JOIN ref_sla_contracts c ON c.app_id = m.app_id
WHERE m.environment = 'prod'
GROUP BY m.app_id, c.sla_ms, c.availability_target
ORDER BY pct_depassement DESC;

-- Les 10 pires dépassements d'une semaine (lecture de 7 partitions seulement)
SELECT event_ts, app_id, endpoint, response_time_ms, sla_ms_applied,
       response_time_ms - sla_ms_applied AS depassement_ms
FROM events_enriched
WHERE event_date BETWEEN '2026-02-22' AND '2026-02-28'
  AND environment = 'prod' AND sla_breach
ORDER BY depassement_ms DESC
LIMIT 10;

-- ---------------------------------------------------------------------
-- Q4. Indicateurs par équipe (avec budget)
-- ---------------------------------------------------------------------
SELECT team_id, team_name,
       SUM(events) AS evenements,
       ROUND(100 * SUM(server_errors) / SUM(events), 2) AS pct_5xx,
       ROUND(100 * SUM(sla_breaches) / SUM(events), 2) AS pct_depassement,
       SUM(incidents) AS incidents,
       SUM(incidents_critiques) AS incidents_critiques,
       MAX(annual_budget) AS budget_annuel,
       MAX(run_budget_ratio) AS part_budget_run
FROM team_monthly_metrics
GROUP BY team_id, team_name
ORDER BY incidents DESC;

-- ---------------------------------------------------------------------
-- Q5. Requête filtrée par partition vs non filtrée
--     Comparer dans les deux plans : "Statistics: Num rows ..." du TableScan
--     et, à l'exécution, le nombre de mappers / octets lus (HDFS_BYTES_READ).
-- ---------------------------------------------------------------------
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events_enriched WHERE event_date = '2026-01-15';  -- 1 partition

EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events_enriched WHERE app_id = 'payment-api';     -- 90 partitions

SELECT COUNT(*) AS filtree_partition FROM events_enriched WHERE event_date = '2026-01-15';
SELECT COUNT(*) AS non_filtree      FROM events_enriched WHERE app_id = 'payment-api';

-- ---------------------------------------------------------------------
-- Q6. Incidents détectés
-- ---------------------------------------------------------------------
SELECT severity, rule, COUNT(*) AS incidents
FROM incidents GROUP BY severity, rule ORDER BY severity, rule;

SELECT incident_id, severity, ROUND(100 * observed_rate, 2) AS taux_pct, events,
       active_deployment_id
FROM incidents
WHERE app_id = 'payment-api'
ORDER BY event_date;

-- ---------------------------------------------------------------------
-- Q7. Effet des déploiements (version réellement active, recalculée)
-- ---------------------------------------------------------------------
SELECT active_deployment_id IS NOT NULL AND active_deployment_id <> 'baseline' AS apres_deploiement,
       split(active_deployment_id, '-')[size(split(active_deployment_id, '-')) - 1] AS vague,
       COUNT(*) AS evenements,
       ROUND(100 * AVG(CASE WHEN is_server_error THEN 1 ELSE 0 END), 2) AS pct_5xx,
       ROUND(100 * AVG(CASE WHEN sla_breach THEN 1 ELSE 0 END), 2) AS pct_depassement
FROM events_enriched
WHERE environment = 'prod'
GROUP BY active_deployment_id IS NOT NULL AND active_deployment_id <> 'baseline',
         split(active_deployment_id, '-')[size(split(active_deployment_id, '-')) - 1]
ORDER BY vague;

-- ---------------------------------------------------------------------
-- Q8. Qualité et audit : dernières exécutions, rejets, drapeaux
-- ---------------------------------------------------------------------
SELECT run_id, statut, process_date, lignes_lues, lignes_valides, lignes_rejetees, duree_s
FROM audit_run_summary ORDER BY run_id DESC LIMIT 5;

SELECT run_id, check_type, check_name, value, pct
FROM audit_quality_checks
WHERE check_type IN ('rejet', 'drapeau')
ORDER BY run_id DESC, check_type, value DESC
LIMIT 20;

SELECT rejection_reason, COUNT(*) AS lignes
FROM audit_rejected_events GROUP BY rejection_reason;

-- ---------------------------------------------------------------------
-- Q9. Jours recopiés : même contenu (heure, application, statut, temps…),
--     seuls les identifiants et la date changent. Invisible pour un contrôle
--     d'event_id (UUID différents). 90 jours -> 31 contenus distincts.
-- ---------------------------------------------------------------------
WITH s AS (
  SELECT event_date,
         SUM(CAST(hash(date_format(event_ts, 'HH:mm:ss'), app_id, environment, status_code,
                       response_time_ms, endpoint, region, error_code) AS BIGINT)) AS signature
  FROM events_enriched
  GROUP BY event_date)
SELECT COUNT(*) AS nb_jours, MIN(event_date) AS premier_jour,
       sort_array(collect_list(event_date)) AS jours_identiques
FROM s
GROUP BY signature
HAVING COUNT(*) > 1
ORDER BY premier_jour
LIMIT 40;
