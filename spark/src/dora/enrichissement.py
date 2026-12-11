"""Enrichissement des logs valides avec les référentiels + colonnes calculées + drapeaux.

Tous les référentiels font quelques lignes : jointures en BROADCAST (copiés sur
chaque executor), donc les 900 000 logs ne bougent pas sur le réseau.
"""
from pyspark.sql import functions as F, Window

from dora.config import ERROR_CODES_SERVEUR, ERROR_CODES_CLIENT


def intervalles_deploiement(deps):
    """Chaque déploiement est actif de deployed_at jusqu'au déploiement suivant
    de la même application (valid_to NULL = encore actif)."""
    w = Window.partitionBy("app_id").orderBy("deployed_at")
    return deps.select(
        F.col("app_id").alias("dep_app_id"),
        F.col("deployment_id").alias("active_deployment_id"),
        F.col("build_version").alias("active_build_version"),
        F.col("strategy").alias("active_deployment_strategy"),
        F.col("deployed_at").alias("valid_from"),
        F.lead("deployed_at").over(w).alias("valid_to"))


def enrichir(v, refs, run_id):
    apps = refs["applications"].select(
        "app_id", "app_name", F.col("team_id").alias("ref_team_id"),
        "criticality", "tier", "primary_region")
    teams = refs["teams"].select(F.col("team_id").alias("ref_team_id"),
                                 "team_name", F.col("domain").alias("team_domain"))
    sla = refs["sla_contracts"].select("app_id", F.col("sla_ms").alias("sla_ms_applied"),
                                       "availability_target")
    services = refs["services"].select(
        "service_name", "app_id", "endpoint", "audience",
        F.col("criticality").alias("service_criticality"))
    deps_log = refs["deployments"].select(
        F.col("deployment_id").alias("deployment_id_log"),
        F.col("app_id").alias("log_dep_app_id"),
        F.col("deployed_at").alias("log_dep_deployed_at"))
    iv = intervalles_deploiement(refs["deployments"])

    df = (v.withColumnRenamed("deployment_id", "deployment_id_log")
           .withColumnRenamed("build_version", "build_version_log")
           .withColumnRenamed("is_sla_breach", "is_sla_breach_log")
           .withColumnRenamed("team_id", "team_id_log"))

    df = (df.join(F.broadcast(apps), "app_id", "inner")          # app connue garantie
            .join(F.broadcast(teams), "ref_team_id", "left")
            .join(F.broadcast(sla), "app_id", "left")
            .join(F.broadcast(services), ["service_name", "app_id", "endpoint"], "left")
            .join(F.broadcast(deps_log), "deployment_id_log", "left"))

    # Déploiement RÉELLEMENT actif au moment de l'événement (jointure par intervalle)
    df = df.join(F.broadcast(iv),
                 (df.app_id == iv.dep_app_id) & (df.event_ts >= iv.valid_from)
                 & (iv.valid_to.isNull() | (df.event_ts < iv.valid_to)),
                 "left")

    status = F.col("status_code")
    df = (df
          # --- colonnes calculées
          .withColumn("team_id", F.col("ref_team_id"))                # le référentiel fait foi
          .withColumn("status_family",
                      F.when(status >= 500, "5xx").when(status >= 400, "4xx")
                       .when(status >= 300, "3xx").otherwise("2xx"))
          .withColumn("is_server_error", status >= 500)
          .withColumn("is_client_error", status.between(400, 499))
          .withColumn("sla_breach", F.col("response_time_ms") > F.col("sla_ms_applied"))
          .withColumn("active_deployment_id",
                      F.coalesce("active_deployment_id", F.lit("baseline")))
          .withColumn("event_month", F.date_format("event_date", "yyyy-MM"))
          # --- drapeaux qualité (la ligne reste utilisable)
          .withColumn("flag_missing_error_code",
                      F.col("severity").isin("WARN", "ERROR") & F.col("error_code").isNull())
          .withColumn("flag_error_code_mismatch",
                      F.col("error_code").isNotNull() & (
                          (status < 400)
                          | (F.col("error_code").isin(ERROR_CODES_SERVEUR) & (status < 500))
                          | (F.col("error_code").isin(ERROR_CODES_CLIENT) & (status >= 500))))
          .withColumn("flag_deployment_after_event",
                      F.coalesce(F.col("log_dep_deployed_at") > F.col("event_ts"), F.lit(False)))
          .withColumn("flag_deployment_unknown",
                      F.col("deployment_id_log").isNotNull() & F.col("log_dep_app_id").isNull())
          .withColumn("flag_sla_mismatch",
                      F.coalesce(F.col("is_sla_breach_log") != F.col("sla_breach"), F.lit(False)))
          .withColumn("flag_team_mismatch", ~F.col("team_id_log").eqNullSafe(F.col("team_id")))
          .withColumn("flag_service_unknown", F.col("audience").isNull())
          .withColumn("flag_region_mismatch", ~F.col("region").eqNullSafe(F.col("primary_region")))
          .withColumn("run_id", F.lit(run_id)))

    return df.select(
        "event_id", "event_ts", "event_hour", "event_month",
        "app_id", "app_name", "criticality", "tier",
        "team_id", "team_name", "team_domain",
        "service_name", "endpoint", "audience", "service_criticality",
        "environment", "region", "primary_region",
        "event_type", "severity", "status_code", "status_family",
        "is_server_error", "is_client_error", "error_code",
        "response_time_ms", "sla_ms_applied", "sla_breach", "is_sla_breach_log",
        "availability_target",
        "active_deployment_id", "active_build_version", "active_deployment_strategy",
        "deployment_id_log", "build_version_log",
        "bytes_in", "bytes_out", "retry_count",
        "request_id", "trace_id", "session_id", "user_type", "channel", "dependency",
        "host", "pod_name", "message",
        "flag_missing_error_code", "flag_error_code_mismatch",
        "flag_deployment_after_event", "flag_deployment_unknown",
        "flag_sla_mismatch", "flag_team_mismatch", "flag_service_unknown",
        "flag_region_mismatch",
        "run_id", "event_date")     # colonne de partition en dernier
