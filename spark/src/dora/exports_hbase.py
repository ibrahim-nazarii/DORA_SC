"""Fichiers TSV (séparateur tabulation, sans en-tête) chargés ensuite par ImportTsv.

1re colonne = RowKey HBase. HBase ne reçoit PAS toutes les données : seulement
ce qui sert aux accès rapides (incidents, statut, requêtes en 5xx, SLA récents).
"""
from pyspark.sql import functions as F

TS = "yyyy-MM-dd HH:mm:ss"


def _s(c):
    return F.coalesce(F.col(c).cast("string"), F.lit(""))


def incidents(inc):
    return inc.select(_s("incident_id"), _s("app_id"), _s("team_id"), _s("event_date"),
                      _s("rule"), _s("observed_rate"), _s("threshold"), _s("events"),
                      _s("severity"), _s("active_deployment_id"))


def app_status(statut):
    return statut.select(_s("app_id"), _s("app_name"), _s("team_id"), _s("criticality"),
                         _s("status"),
                         F.date_format("last_event_ts", TS),
                         _s("last_status_code"), _s("last_response_ms"),
                         _s("active_deployment_id"), _s("active_build_version"),
                         _s("last_day_error_rate_5xx"), _s("last_day_sla_breach_rate"),
                         _s("incidents_total"), _s("last_incident_date"))


def events_by_request(events):
    """Requêtes en échec serveur (5xx), prod et preprod : ~8 % des événements.

    RowKey = request_id RENVERSÉ. Les request_id (req-AAAAMMJJ-nnnnnnnn) se suivent :
    écrits tels quels, ils tomberaient tous dans la même région (hotspot). Renversé,
    la clé commence par le dernier chiffre du compteur (0 à 9, réparti uniformément)
    et reste calculable par le client : 'req-…'.reverse dans le shell HBase.
    """
    return (events.filter("is_server_error")
            .select(F.reverse("request_id"), _s("request_id"),
                    F.date_format("event_ts", TS), _s("event_date"),
                    _s("app_id"), _s("environment"), _s("endpoint"), _s("status_code"),
                    _s("response_time_ms"), _s("error_code"), _s("trace_id"),
                    _s("active_deployment_id"), _s("event_id")))


def sla_breaches_recent(events, jours):
    """Dépassements SLA en prod des `jours` derniers jours DES DONNÉES.

    RowKey = app_id#timestamp_inversé#request_id : les plus récents d'abord
    dans un scan par préfixe d'application.
    """
    fin = events.agg(F.max("event_date")).first()[0]
    rev = F.lpad((F.lit(9999999999) - F.unix_timestamp("event_ts")).cast("string"), 10, "0")
    return (events.filter((F.col("environment") == "prod") & F.col("sla_breach")
                          & (F.col("event_date") > F.date_sub(F.lit(fin), jours)))
            .select(F.concat_ws("#", "app_id", rev, "request_id"),
                    F.date_format("event_ts", TS), _s("event_date"), _s("endpoint"),
                    _s("response_time_ms"), _s("sla_ms_applied"), _s("request_id")))
