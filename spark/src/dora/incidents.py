"""Détection des incidents : une application, un jour, en production.

R1 : taux de 5xx >= seuil_5xx      (l'application échoue trop)
R2 : taux de dépassement SLA >= seuil_sla   (l'application est trop lente)
Uniquement si le volume du jour >= volume_min (sinon le taux n'a pas de sens).
Une ligne par règle déclenchée : un même jour peut produire R1 et R2.
"""
from pyspark.sql import functions as F

from dora.indicateurs import severite


def detecter(metriques_jour, seuil_5xx, seuil_sla, volume_min, run_id):
    base = metriques_jour.filter((F.col("environment") == "prod")
                                 & (F.col("events") >= volume_min))

    def regle(code, libelle, colonne, seuil):
        return (base.filter(F.col(colonne) >= seuil)
                .select("app_id", "app_name", "team_id", "criticality", "event_date",
                        "event_month", "events", "server_errors", "sla_breaches",
                        "active_deployment_id",
                        F.lit(code).alias("rule"), F.lit(libelle).alias("rule_label"),
                        F.col(colonne).alias("observed_rate"),
                        F.lit(seuil).cast("double").alias("threshold")))

    inc = regle("R1", "taux_5xx_eleve", "error_rate_5xx", seuil_5xx).unionByName(
          regle("R2", "taux_depassement_sla_eleve", "sla_breach_rate", seuil_sla))
    return (inc
            .withColumn("incident_id", F.concat_ws("#", "app_id",
                                                   F.col("event_date").cast("string"), "rule"))
            .withColumn("severity", severite(F.col("criticality")))
            .withColumn("run_id", F.lit(run_id))
            .select("incident_id", "app_id", "app_name", "team_id", "criticality",
                    "severity", "event_date", "event_month", "rule", "rule_label",
                    "observed_rate", "threshold", "events", "server_errors",
                    "sla_breaches", "active_deployment_id", "run_id"))
