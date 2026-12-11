"""Indicateurs opérationnels, calculés à partir de processed/events_enriched COMPLET.

Ils sont recalculés entièrement à chaque exécution : quelques secondes sur des
données déjà typées en Parquet, et ils restent toujours cohérents avec les
événements (même après la relance d'une seule date).
"""
from pyspark.sql import functions as F

from dora.config import SEVERITE_INCIDENT


def _taux(num, den):
    return F.round(F.col(num) / F.col(den), 4)


def metriques_app_jour(events):
    """Une ligne par jour x application x environnement."""
    return (events
            .groupBy("event_date", "event_month", "app_id", "app_name", "team_id",
                     "team_name", "criticality", "environment", "sla_ms_applied")
            .agg(F.count("*").alias("events"),
                 F.sum(F.col("is_server_error").cast("int")).alias("server_errors"),
                 F.sum(F.col("is_client_error").cast("int")).alias("client_errors"),
                 F.sum(F.col("sla_breach").cast("int")).alias("sla_breaches"),
                 F.round(F.avg("response_time_ms"), 1).alias("avg_response_ms"),
                 F.expr("percentile_approx(response_time_ms, 0.95)").alias("p95_response_ms"),
                 F.max("response_time_ms").alias("max_response_ms"),
                 F.expr("max_by(active_deployment_id, event_ts)").alias("active_deployment_id"))
            .withColumn("error_rate_5xx", _taux("server_errors", "events"))
            .withColumn("error_rate_4xx", _taux("client_errors", "events"))
            .withColumn("sla_breach_rate", _taux("sla_breaches", "events")))


def metriques_equipe_mois(metriques_jour, incidents, budgets):
    """Indicateurs par équipe et par mois (prod), avec le budget de l'équipe."""
    prod = metriques_jour.filter(F.col("environment") == "prod")
    agg = (prod.groupBy("event_month", "team_id", "team_name")
           .agg(F.countDistinct("app_id").alias("applications"),
                F.sum("events").alias("events"),
                F.sum("server_errors").alias("server_errors"),
                F.sum("sla_breaches").alias("sla_breaches"),
                F.round(F.sum(F.col("avg_response_ms") * F.col("events"))
                        / F.sum("events"), 1).alias("avg_response_ms"))
           .withColumn("error_rate_5xx", _taux("server_errors", "events"))
           .withColumn("sla_breach_rate", _taux("sla_breaches", "events")))
    inc = (incidents.groupBy("event_month", "team_id")
           .agg(F.count("*").alias("incidents"),
                F.sum((F.col("severity") == "critique").cast("int")).alias("incidents_critiques")))
    b = budgets.select("team_id", "budget_year", "currency", "annual_budget",
                       "run_budget", "run_budget_ratio")
    return (agg.join(inc, ["event_month", "team_id"], "left")
               .fillna(0, ["incidents", "incidents_critiques"])
               .join(F.broadcast(b), "team_id", "left"))


def statut_applications(events, metriques_jour, incidents):
    """Dernier état connu de chaque application en production."""
    prod = events.filter(F.col("environment") == "prod")
    dernier = (prod.groupBy("app_id", "app_name", "team_id", "criticality")
               .agg(F.max("event_ts").alias("last_event_ts"),
                    F.expr("max_by(status_code, event_ts)").alias("last_status_code"),
                    F.expr("max_by(response_time_ms, event_ts)").alias("last_response_ms"),
                    F.expr("max_by(active_deployment_id, event_ts)").alias("active_deployment_id"),
                    F.expr("max_by(active_build_version, event_ts)").alias("active_build_version"))
               .withColumn("last_date", F.to_date("last_event_ts")))
    jour = (metriques_jour.filter(F.col("environment") == "prod")
            .select("app_id", F.col("event_date").alias("last_date"),
                    F.col("error_rate_5xx").alias("last_day_error_rate_5xx"),
                    F.col("sla_breach_rate").alias("last_day_sla_breach_rate")))
    inc = (incidents.groupBy("app_id")
           .agg(F.count("*").alias("incidents_total"),
                F.max("event_date").alias("last_incident_date")))
    return (dernier.join(jour, ["app_id", "last_date"], "left")
                   .join(inc, "app_id", "left")
                   .fillna(0, ["incidents_total"])
                   .withColumn("status",
                               F.when(F.col("last_incident_date") == F.col("last_date"),
                                      "degrade").otherwise("ok")))


def severite(col_criticite):
    m = F.create_map(*[F.lit(x) for kv in SEVERITE_INCIDENT.items() for x in kv])
    return F.coalesce(m[col_criticite], F.lit("mineur"))


def signatures_jours(events):
    """Empreinte du CONTENU de chaque jour, indépendante des identifiants et de la date.

    Somme des hachages de (heure:min:s, application, environnement, statut, temps,
    endpoint, région, error_code) : deux jours avec la même empreinte contiennent
    exactement les mêmes événements. Détecte des jours « recopiés » qu'aucun
    contrôle d'event_id ne voit (les UUID sont différents).
    """
    h = F.xxhash64(F.date_format("event_ts", "HH:mm:ss"), "app_id", "environment",
                   "status_code", "response_time_ms", "endpoint", "region", "error_code")
    return events.groupBy("event_date").agg(F.sum(h).alias("signature"),
                                            F.count("*").alias("events"))
