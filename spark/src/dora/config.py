"""Constantes du projet DORA : colonnes, types, champs obligatoires, seuils par défaut.

Tout ce qui est une « règle métier » est ici, au même endroit, pour être relu
et justifié facilement (et modifié sans toucher au reste du code).
"""
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               LongType, DoubleType)

# --- Logs bruts : les 30 colonnes, dans l'ordre du fichier CSV --------------
LOG_COLUMNS = [
    "event_id", "event_ts", "event_date", "event_hour", "app_id", "team_id",
    "service_name", "environment", "region", "endpoint", "event_type", "severity",
    "status_code", "response_time_ms", "bytes_in", "bytes_out", "request_id",
    "trace_id", "session_id", "user_type", "channel", "dependency", "deployment_id",
    "build_version", "host", "pod_name", "retry_count", "error_code",
    "is_sla_breach", "message",
]
# Lecture TOUT EN TEXTE : une valeur invalide doit être vue et rejetée avec une
# raison, pas devenir NULL en silence.
LOG_SCHEMA_TEXTE = StructType([StructField(c, StringType(), True) for c in LOG_COLUMNS])

# Colonnes converties en entier
INT_COLUMNS = ["event_hour", "status_code", "response_time_ms", "bytes_in",
               "bytes_out", "retry_count"]

# Sans ces champs, une ligne est inutilisable (dédoublonnage, partition,
# jointure SLA/équipe, indicateurs).
MANDATORY_COLUMNS = ["event_id", "event_ts", "event_date", "app_id", "environment",
                     "status_code", "response_time_ms"]

ENVIRONMENTS = ["prod", "preprod"]
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"

# error_code « côté serveur » (attendus sur un 5xx) et « côté demandeur » (4xx)
ERROR_CODES_SERVEUR = ["HTTP_500", "DEPENDENCY_DOWN", "TIMEOUT"]
ERROR_CODES_CLIENT = ["VALIDATION_ERROR"]

# --- Référentiels : schémas explicites (lecture en FAILFAST) ---------------
REF_SCHEMAS = {
    "applications": StructType([
        StructField("app_id", StringType()), StructField("app_name", StringType()),
        StructField("team_id", StringType()), StructField("criticality", StringType()),
        StructField("runtime", StringType()), StructField("tier", StringType()),
        StructField("primary_region", StringType())]),
    "teams": StructType([
        StructField("team_id", StringType()), StructField("team_name", StringType()),
        StructField("domain", StringType()), StructField("location", StringType())]),
    "team_budgets": StructType([
        StructField("team_id", StringType()), StructField("budget_year", IntegerType()),
        StructField("currency", StringType()), StructField("annual_budget", LongType()),
        StructField("cloud_budget", LongType()), StructField("run_budget", LongType()),
        StructField("compliance_budget", LongType()),
        StructField("run_budget_ratio", DoubleType()),
        StructField("budget_domain", StringType())]),
    "services": StructType([
        StructField("service_name", StringType()), StructField("app_id", StringType()),
        StructField("endpoint", StringType()), StructField("audience", StringType()),
        StructField("criticality", StringType())]),
    "sla_contracts": StructType([
        StructField("app_id", StringType()), StructField("sla_ms", IntegerType()),
        StructField("availability_target", DoubleType()),
        StructField("rto_minutes", IntegerType()), StructField("rpo_minutes", IntegerType())]),
    "deployments": StructType([
        StructField("deployment_id", StringType()), StructField("app_id", StringType()),
        StructField("build_version", StringType()), StructField("deployed_at", StringType()),
        StructField("strategy", StringType())]),
}

# --- Règles d'incident (valeurs par défaut, modifiables en paramètre) -------
SEUIL_TAUX_5XX = 0.10        # R1 : normal ≈ 8 %, bruit ≈ ±1,1 point
SEUIL_TAUX_SLA = 0.33        # R2 : normal ≈ 30 %, bruit ≈ ±1,8 point
VOLUME_MIN = 100             # en dessous, un taux journalier n'a pas de sens
JOURS_SLA_RECENTS = 7        # fenêtre de la table HBase sla_breaches_recent

# Sévérité d'un incident selon la criticité de l'application
SEVERITE_INCIDENT = {"critical": "critique", "high": "majeur",
                     "medium": "mineur", "low": "mineur"}
