"""Lecture de raw (logs) et de reference (référentiels)."""
from pyspark.sql import functions as F

from dora.config import LOG_SCHEMA_TEXTE, REF_SCHEMAS


def chemin_logs(base, process_date=None):
    """Tous les jours, ou un seul dossier year=/month=/day= (on ne lit que lui)."""
    racine = f"{base}/raw/application_logs"
    if process_date is None:
        return racine
    y, m, d = process_date.split("-")
    return f"{racine}/year={y}/month={m}/day={d}"


def lire_logs(spark, base, process_date=None):
    racine = f"{base}/raw/application_logs"
    logs = (spark.read
            .option("header", True)
            .option("basePath", racine)      # garde year/month/day même pour 1 jour
            .schema(LOG_SCHEMA_TEXTE)
            .csv(chemin_logs(base, process_date)))
    # Date déduite du DOSSIER (pour vérifier que la ligne est rangée au bon endroit)
    return (logs
            .withColumn("source_file", F.input_file_name())
            .withColumn("partition_date", F.expr("make_date(year, month, day)"))
            .drop("year", "month", "day"))


def lire_reference(spark, base, nom):
    """Référentiels : schéma imposé + FAILFAST.

    Un référentiel faux fausserait TOUTES les lignes : on préfère arrêter le
    pipeline plutôt que de continuer avec un SLA ou une équipe illisible.
    """
    return (spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .schema(REF_SCHEMAS[nom])
            .csv(f"{base}/reference/{nom}"))


def lire_references(spark, base):
    refs = {nom: lire_reference(spark, base, nom) for nom in REF_SCHEMAS}
    refs["deployments"] = refs["deployments"].withColumn(
        "deployed_at", F.to_timestamp("deployed_at", "yyyy-MM-dd'T'HH:mm:ss"))
    return refs
