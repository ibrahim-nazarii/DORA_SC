"""Phase 1 - Exploration des données du projet DORA.

Lit raw et reference SANS RIEN ÉCRIRE, et affiche un état des lieux :
volumes, valeurs vides, valeurs non convertibles, doublons, cohérence interne,
cohérence avec les référentiels, répartitions.

Usage :
  spark-submit --master yarn --deploy-mode client \\
    spark/exploration/explorer_donnees.py --base-path /user/hadoop/datalake
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

LOG_COLUMNS = [
    "event_id", "event_ts", "event_date", "event_hour", "app_id", "team_id",
    "service_name", "environment", "region", "endpoint", "event_type", "severity",
    "status_code", "response_time_ms", "bytes_in", "bytes_out", "request_id",
    "trace_id", "session_id", "user_type", "channel", "dependency", "deployment_id",
    "build_version", "host", "pod_name", "retry_count", "error_code",
    "is_sla_breach", "message",
]
INT_COLUMNS = ["event_hour", "status_code", "response_time_ms", "bytes_in",
               "bytes_out", "retry_count"]


def titre(texte):
    print("\n" + "=" * 90 + "\n" + texte + "\n" + "=" * 90)


def ligne(libelle, valeur):
    print(f"  {libelle:<62} {valeur}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-path", required=True)
    args = parser.parse_args()
    base = args.base_path.rstrip("/")

    spark = (SparkSession.builder
             .appName("dora-phase1-exploration")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # ------------------------------------------------------------------ lecture
    # Tout en texte : on veut VOIR les valeurs qui ne se convertissent pas,
    # au lieu de les laisser devenir NULL en silence.
    schema = StructType([StructField(c, StringType(), True) for c in LOG_COLUMNS])
    logs = (spark.read.option("header", True).schema(schema)
            .csv(f"{base}/raw/application_logs")
            .withColumn("source_file", F.input_file_name()))
    logs = logs.withColumn(
        "partition_date",
        F.concat_ws("-", F.col("year").cast("string"),
                    F.lpad(F.col("month").cast("string"), 2, "0"),
                    F.lpad(F.col("day").cast("string"), 2, "0")))
    logs.cache()

    def ref(nom):
        return (spark.read.option("header", True).option("inferSchema", True)
                .csv(f"{base}/reference/{nom}"))

    apps, sla, deps = ref("applications"), ref("sla_contracts"), ref("deployments")
    services, teams, budgets = ref("services"), ref("teams"), ref("team_budgets")

    # ------------------------------------------------------------------ 1 volumes
    titre("1. VOLUMES")
    total = logs.count()
    ligne("Lignes lues", total)
    ligne("Fichiers lus", logs.select("source_file").distinct().count())
    jours = logs.groupBy("partition_date").count()
    stats = jours.agg(F.count("*").alias("n"), F.min("count").alias("mn"),
                      F.max("count").alias("mx"), F.avg("count").alias("moy")).first()
    ligne("Jours (partitions)", stats["n"])
    ligne("Lignes par jour : min / max / moyenne",
          f"{stats['mn']} / {stats['mx']} / {stats['moy']:.0f}")
    bornes = logs.agg(F.min("partition_date"), F.max("partition_date")).first()
    ligne("Première / dernière date", f"{bornes[0]} / {bornes[1]}")
    print("\n  Référentiels :")
    for nom, df in [("applications", apps), ("teams", teams), ("team_budgets", budgets),
                    ("services", services), ("sla_contracts", sla),
                    ("deployments", deps)]:
        ligne(f"    {nom}", f"{df.count()} lignes, colonnes : {', '.join(df.columns)}")

    # ------------------------------------------------------------------ 2 vides
    titre("2. VALEURS VIDES (NULL) PAR COLONNE")
    vides = logs.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                         for c in LOG_COLUMNS]).first().asDict()
    for c in LOG_COLUMNS:
        if vides[c]:
            ligne(c, f"{vides[c]} ({100 * vides[c] / total:.1f} %)")
    if not any(vides.values()):
        ligne("Aucune colonne vide", "")
    print("\n  error_code vide, par sévérité :")
    (logs.groupBy("severity")
         .agg(F.count("*").alias("lignes"),
              F.sum(F.col("error_code").isNull().cast("int")).alias("error_code_vide"))
         .orderBy("severity").show(truncate=False))

    # ------------------------------------------------------------------ 3 types
    titre("3. VALEURS QUI NE SE CONVERTISSENT PAS DANS LEUR TYPE")
    typed = logs
    for c in INT_COLUMNS:
        typed = typed.withColumn(c + "_int", F.col(c).cast("int"))
    typed = (typed.withColumn("ts", F.to_timestamp("event_ts"))
                  .withColumn("dt", F.to_date("event_date")))
    for c in INT_COLUMNS:
        ligne(f"{c} non entier", typed.filter(F.col(c).isNotNull() & F.col(c + "_int").isNull()).count())
    ligne("event_ts non convertible en date-heure",
          typed.filter(F.col("event_ts").isNotNull() & F.col("ts").isNull()).count())
    ligne("event_date non convertible en date",
          typed.filter(F.col("event_date").isNotNull() & F.col("dt").isNull()).count())
    ligne("is_sla_breach différent de true / false",
          typed.filter(~F.col("is_sla_breach").isin("true", "false")).count())

    # ------------------------------------------------------------------ 4 valeurs
    titre("4. VALEURS IMPOSSIBLES OU SUSPECTES")
    ligne("response_time_ms négatif", typed.filter(F.col("response_time_ms_int") < 0).count())
    ligne("response_time_ms = 0", typed.filter(F.col("response_time_ms_int") == 0).count())
    ligne("bytes_in ou bytes_out négatif",
          typed.filter((F.col("bytes_in_int") < 0) | (F.col("bytes_out_int") < 0)).count())
    ligne("retry_count négatif", typed.filter(F.col("retry_count_int") < 0).count())
    ligne("status_code hors de 100-599",
          typed.filter((F.col("status_code_int") < 100) | (F.col("status_code_int") > 599)).count())
    ligne("event_hour hors de 0-23",
          typed.filter((F.col("event_hour_int") < 0) | (F.col("event_hour_int") > 23)).count())
    print("\n  Minimum / maximum des mesures :")
    typed.agg(*[f(F.col(c + "_int")).alias(f"{n}_{c}") for c in
                ["response_time_ms", "bytes_in", "bytes_out", "retry_count"]
                for f, n in [(F.min, "min"), (F.max, "max")]]).show(vertical=True)

    # ------------------------------------------------------------------ 5 doublons
    titre("5. DOUBLONS")
    ligne("event_id en double (lignes en trop)",
          total - logs.select("event_id").distinct().count())
    ligne("request_id en double (lignes en trop)",
          total - logs.select("request_id").distinct().count())
    ligne("Lignes entièrement identiques en double",
          total - logs.drop("source_file").distinct().count())

    # ------------------------------------------------------------------ 6 dates
    titre("6. COHÉRENCE INTERNE DES DATES")
    ligne("event_date différente de la date de event_ts",
          typed.filter(F.col("dt") != F.to_date("ts")).count())
    ligne("event_hour différente de l'heure de event_ts",
          typed.filter(F.col("event_hour_int") != F.hour("ts")).count())
    ligne("event_date différente du dossier year=/month=/day=",
          typed.filter(F.col("event_date") != F.col("partition_date")).count())

    # ------------------------------------------------------------------ 7 sévérité
    titre("7. SÉVÉRITÉ ET CODE HTTP")
    famille = (F.when(F.col("status_code_int") >= 500, "5xx")
                .when(F.col("status_code_int") >= 400, "4xx")
                .when(F.col("status_code_int") >= 300, "3xx")
                .otherwise("2xx"))
    (typed.withColumn("famille_http", famille)
          .groupBy("severity").pivot("famille_http").count()
          .orderBy("severity").show(truncate=False))
    print("  status_code, error_code :")
    (typed.groupBy("status_code").pivot("error_code").count()
          .orderBy("status_code").show(truncate=False))

    # ------------------------------------------------------------------ 8 référentiels
    titre("8. COHÉRENCE AVEC LES RÉFÉRENTIELS")
    a = apps.select("app_id", F.col("team_id").alias("ref_team_id"),
                    "criticality", "primary_region")
    j = typed.join(F.broadcast(a), "app_id", "left")
    ligne("app_id absente de applications", j.filter(F.col("ref_team_id").isNull()).count())
    ligne("team_id du log différente de celle du référentiel",
          j.filter(F.col("ref_team_id").isNotNull() & (F.col("team_id") != F.col("ref_team_id"))).count())
    ligne("team_id absente de teams",
          typed.join(F.broadcast(teams.select("team_id")), "team_id", "left_anti").count())
    s = services.select("service_name", "app_id", "endpoint")
    ligne("(service_name, app_id, endpoint) absent de services",
          typed.join(F.broadcast(s), ["service_name", "app_id", "endpoint"], "left_anti").count())
    ligne("region différente de primary_region de l'application",
          j.filter(F.col("region") != F.col("primary_region")).count())

    d = deps.select("deployment_id", F.col("app_id").alias("dep_app_id"),
                    F.col("build_version").alias("dep_build"),
                    F.to_timestamp("deployed_at").alias("deployed_at"))
    jd = typed.join(F.broadcast(d), "deployment_id", "left")
    ligne("deployment_id absent de deployments", jd.filter(F.col("dep_app_id").isNull()).count())
    ligne("deployment_id d'une autre application",
          jd.filter(F.col("dep_app_id") != F.col("app_id")).count())
    ligne("build_version différente de celle du déploiement",
          jd.filter(F.col("dep_build") != F.col("build_version")).count())
    ligne("événement ANTÉRIEUR à la date de son déploiement",
          jd.filter(F.col("ts") < F.col("deployed_at")).count())
    print("\n  Dates de déploiement disponibles :")
    deps.groupBy("deployed_at").count().orderBy("deployed_at").show(truncate=False)

    # ------------------------------------------------------------------ 9 SLA
    titre("9. DÉPASSEMENTS DE SLA : LE LOG CONTRE LE CONTRAT")
    js = typed.join(F.broadcast(sla.select("app_id", "sla_ms")), "app_id", "left")
    js = js.withColumn("sla_calcule", F.col("response_time_ms_int") > F.col("sla_ms"))
    ligne("is_sla_breach = true dans le log", js.filter(F.col("is_sla_breach") == "true").count())
    ligne("Dépassements recalculés (response_time_ms > sla_ms)",
          js.filter(F.col("sla_calcule")).count())
    ligne("Lignes où le log et le recalcul ne sont pas d'accord",
          js.filter(F.col("sla_calcule") != (F.col("is_sla_breach") == "true")).count())
    print("\n  Par application (production) :")
    (js.filter(F.col("environment") == "prod").groupBy("app_id", "sla_ms")
       .agg(F.count("*").alias("evenements"),
            F.round(100 * F.avg(F.col("sla_calcule").cast("int")), 1).alias("pct_depassement"),
            F.round(F.avg("response_time_ms_int"), 0).alias("temps_moyen_ms"),
            F.round(100 * F.avg((F.col("status_code_int") >= 500).cast("int")), 1).alias("pct_5xx"))
       .orderBy(F.desc("pct_depassement")).show(truncate=False))

    # ------------------------------------------------------------------ 10 répartitions
    titre("10. RÉPARTITIONS")
    for c in ["environment", "severity", "event_type", "region", "channel",
              "user_type", "dependency"]:
        print(f"  {c} :")
        typed.groupBy(c).count().orderBy(F.desc("count")).show(truncate=False)
    print("  Événements par application :")
    typed.groupBy("app_id").count().orderBy(F.desc("count")).show(truncate=False)

    titre("FIN DE L'EXPLORATION : rien n'a été écrit dans HDFS")
    spark.stop()


if __name__ == "__main__":
    main()
