# 02 – Schémas

## Logs bruts (raw) : 30 colonnes, lues en texte puis typées

Lecture avec un schéma **imposé, tout en `string`** (`config.LOG_SCHEMA_TEXTE`), jamais `inferSchema` :
une valeur invalide est détectée et rejetée avec sa raison, au lieu de devenir NULL sans message.

| Colonne | Type après conversion | Obligatoire | Remarque |
|---|---|:---:|---|
| `event_id` | string | ✔ | UUID, clé de dédoublonnage |
| `event_ts` | timestamp (`yyyy-MM-dd'T'HH:mm:ss`, UTC) | ✔ | |
| `event_date` | date | ✔ | colonne de partition de `events_enriched` |
| `event_hour` | int | | contrôlée contre `event_ts` |
| `app_id` | string | ✔ | doit exister dans `applications` |
| `team_id` | string | | remplacée par l'équipe du référentiel |
| `service_name`, `endpoint` | string | | contrôlés contre `services` |
| `environment` | string | ✔ | `prod` ou `preprod` |
| `region`, `event_type`, `severity`, `user_type`, `channel`, `dependency` | string | | |
| `status_code` | int | ✔ | 100 à 599 |
| `response_time_ms` | int | ✔ | ≥ 0 |
| `bytes_in`, `bytes_out`, `retry_count` | int | | ≥ 0 |
| `request_id`, `trace_id`, `session_id`, `host`, `pod_name`, `message` | string | | |
| `deployment_id`, `build_version` | string | | gardées en `*_log` (peu fiables) |
| `error_code` | string | | peu fiable (vide ou aléatoire) |
| `is_sla_breach` | boolean | | gardée en `is_sla_breach_log`, recalculée |

Référentiels : schémas imposés (`config.REF_SCHEMAS`), lecture en mode `FAILFAST` (un référentiel
illisible arrête le pipeline : il fausserait toutes les lignes).

## `processed/events_enriched` : 57 colonnes (Parquet, partition `event_date`)

| Origine | Colonnes | Calcul |
|---|---|---|
| **Log, typé** (26) | `event_id`, `event_ts`, `event_date`, `event_hour`, `app_id`, `service_name`, `endpoint`, `environment`, `region`, `event_type`, `severity`, `status_code`, `error_code`, `response_time_ms`, `bytes_in`, `bytes_out`, `retry_count`, `request_id`, `trace_id`, `session_id`, `user_type`, `channel`, `dependency`, `host`, `pod_name`, `message` | conversion de type |
| **Log, renommées** (3) | `deployment_id_log`, `build_version_log`, `is_sla_breach_log` | conservées pour comparaison |
| **Référentiels** (11) | `app_name`, `criticality`, `tier`, `primary_region`, `team_id` (applications) ; `team_name`, `team_domain` (teams) ; `sla_ms_applied`, `availability_target` (sla_contracts) ; `audience`, `service_criticality` (services) | jointures broadcast |
| **Calculées** (9) | `status_family` | 5xx / 4xx / 3xx / 2xx selon `status_code` |
| | `is_server_error` | `status_code >= 500` |
| | `is_client_error` | `400 <= status_code <= 499` |
| | `sla_breach` | `response_time_ms > sla_ms_applied` (contrat) |
| | `active_deployment_id`, `active_build_version`, `active_deployment_strategy` | déploiement de l'application dont l'intervalle `[deployed_at, deployed_at suivant[` contient `event_ts` ; `baseline` sinon |
| | `event_month` | `yyyy-MM` de `event_date` |
| | `run_id` | horodatage UTC de l'exécution qui a écrit la ligne |
| **Drapeaux** (8) | voir `04_qualite_audit.md` | booléens, la ligne reste utilisable |

## Tables agrégées (Parquet)

### `app_daily_metrics` (partition `event_month`) : jour × application × environnement, 2 160 lignes
Clés : `event_date`, `app_id`, `app_name`, `team_id`, `team_name`, `criticality`, `environment`, `sla_ms_applied`.
Mesures : `events`, `server_errors`, `client_errors`, `sla_breaches`, `error_rate_5xx`, `error_rate_4xx`,
`sla_breach_rate` (taux = somme ÷ events), `avg_response_ms`, `p95_response_ms` (`percentile_approx`),
`max_response_ms`, `active_deployment_id` (déploiement actif au dernier événement du jour).

### `incidents` : une ligne par règle déclenchée, 55 lignes
`incident_id` (`app_id#date#règle`), `app_id`, `app_name`, `team_id`, `criticality`, `severity`
(critical → critique, high → majeur, medium et low → mineur), `event_date`, `event_month`, `rule` (R1 / R2),
`rule_label`, `observed_rate`, `threshold`, `events`, `server_errors`, `sla_breaches`, `active_deployment_id`, `run_id`.

### `team_monthly_metrics` : équipe × mois (prod), 18 lignes
`applications`, `events`, `server_errors`, `sla_breaches`, `error_rate_5xx`, `sla_breach_rate`,
`avg_response_ms` (moyenne pondérée par le volume), `incidents`, `incidents_critiques`,
`budget_year`, `currency`, `annual_budget`, `run_budget`, `run_budget_ratio` (team_budgets).

### `app_status` : dernier état de chaque application (prod), 12 lignes
`last_event_ts`, `last_status_code`, `last_response_ms`, `active_deployment_id`, `active_build_version`
(valeurs du dernier événement, `max_by`), `last_date`, `last_day_error_rate_5xx`, `last_day_sla_breach_rate`,
`incidents_total`, `last_incident_date`, `status` (`degrade` si incident le dernier jour, sinon `ok`).

## Audit (Parquet, partition `run_id`)
- `rejected_events` : les 30 colonnes **en texte d'origine** + `source_file`, `rejection_reason`, `event_date_dossier`.
- `run_summary` : `statut`, `process_date`, `base_path`, `spark_version`, `yarn_application_id`, `dates_traitees`,
  `lignes_lues`, `lignes_valides`, `lignes_rejetees`, `lignes_ecrites_events_enriched`, les 2 contrôles booléens, seuils, `duree_s`.
- `quality_checks` : `check_type` (rejet / drapeau / sortie), `check_name`, `value`, `pct`.
