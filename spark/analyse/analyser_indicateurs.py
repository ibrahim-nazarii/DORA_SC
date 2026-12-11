"""Phase 6 - Analyse : indicateurs complémentaires pour l'interprétation.

Lit processed/ (rien n'est écrit). Reproduit les chiffres de docs/06_analyse.md.
  spark-submit --master yarn --deploy-mode client spark/analyse/analyser_indicateurs.py \
      --base-path /user/hadoop/datalake 2>/dev/null | tee logs/analyse.txt
"""
import argparse

from pyspark.sql import SparkSession, functions as F

a = argparse.ArgumentParser()
a.add_argument("--base-path", required=True)
base = a.parse_args().base_path.rstrip("/")

s = (SparkSession.builder.appName("dora-phase6-analyse")
     .config("spark.sql.shuffle.partitions", "8")
     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
s.sparkContext.setLogLevel("ERROR")

e = s.read.parquet(f"{base}/processed/events_enriched").cache()
p = e.filter("environment = 'prod'")
m = s.read.parquet(f"{base}/processed/app_daily_metrics").filter("environment = 'prod'")
inc = s.read.parquet(f"{base}/processed/incidents")


def pct(c):
    return F.round(100 * F.avg(F.col(c).cast("int")), 2)


def titre(t):
    print("\n" + "=" * 78 + "\n" + t + "\n" + "=" * 78)


titre("1. Prod contre preprod")
e.groupBy("environment").agg(F.count("*").alias("evenements"), pct("is_server_error").alias("pct_5xx"),
                             pct("is_client_error").alias("pct_4xx"),
                             pct("sla_breach").alias("pct_depassement")).show()

titre("2. Disponibilité observée contre objectif, et latence relative au SLA (prod)")
(p.groupBy("app_id", "criticality", "availability_target", "sla_ms_applied")
  .agg(F.count("*").alias("evenements"),
       F.round(100 - 100 * F.avg(F.col("is_server_error").cast("int")), 2).alias("dispo_obs"),
       F.expr("percentile_approx(response_time_ms, 0.5)").alias("p50"),
       F.expr("percentile_approx(response_time_ms, 0.95)").alias("p95"),
       F.expr("percentile_approx(response_time_ms, 0.99)").alias("p99"))
  .withColumn("budget_erreur_conso_x",
              F.round((100 - F.col("dispo_obs")) / (100 - F.col("availability_target")), 1))
  .withColumn("p50_sur_sla", F.round(F.col("p50") / F.col("sla_ms_applied"), 2))
  .withColumn("p95_sur_sla", F.round(F.col("p95") / F.col("sla_ms_applied"), 2))
  .withColumn("p99_sur_sla", F.round(F.col("p99") / F.col("sla_ms_applied"), 2))
  .orderBy("app_id").show(20, False))

titre("3. Variabilité journalière (prod, app x jour) : bruit statistique ?")
(m.agg(F.count("*").alias("app_jours"),
       F.round(100 * F.avg("error_rate_5xx"), 2).alias("moy_5xx"),
       F.round(100 * F.stddev("error_rate_5xx"), 2).alias("ecart_type_5xx"),
       F.round(100 * F.min("error_rate_5xx"), 2).alias("min_5xx"),
       F.round(100 * F.max("error_rate_5xx"), 2).alias("max_5xx"),
       F.round(100 * F.avg("sla_breach_rate"), 2).alias("moy_sla"),
       F.round(100 * F.stddev("sla_breach_rate"), 2).alias("ecart_type_sla"),
       F.round(F.avg("events"), 0).alias("evenements_moy"))
  .withColumn("ecart_type_theorique_5xx",
              F.round(100 * F.sqrt(F.col("moy_5xx") / 100 * (1 - F.col("moy_5xx") / 100)
                                   / F.col("evenements_moy")), 2))
  .withColumn("ecart_type_theorique_sla",
              F.round(100 * F.sqrt(F.col("moy_sla") / 100 * (1 - F.col("moy_sla") / 100)
                                   / F.col("evenements_moy")), 2))
  .show(vertical=True))

titre("4. Facteurs testés (prod) : écart min-max du taux de 5xx et de dépassement")
facteurs = ["event_hour", "dependency", "channel", "user_type", "event_type", "region",
            "retry_count", "active_deployment_id"]
p2 = p.withColumn("jour_semaine", F.date_format("event_ts", "E"))
for c in facteurs + ["jour_semaine"]:
    r = (p2.groupBy(c).agg(pct("is_server_error").alias("a"), pct("sla_breach").alias("b"))
           .agg(F.count("*"), F.min("a"), F.max("a"), F.min("b"), F.max("b")).first())
    print(f"  {c:<22} {r[0]:>3} groupes   5xx {r[1]:>5} - {r[2]:<5} %   dépassement {r[3]:>5} - {r[4]:<5} %")

titre("5. Incidents")
print("  lignes d'incident      :", inc.count())
print("  jours-application      :", inc.select("app_id", "event_date").distinct().count())
print("  situations distinctes  :",
      inc.select("app_id", "rule", "events", "server_errors", "sla_breaches").distinct().count())
inc.groupBy("app_id", "criticality").count().orderBy(F.desc("count")).show(12, False)
inc.groupBy("event_month").count().orderBy("event_month").show()

titre("6. Jours recopiés")
h = F.xxhash64(F.date_format("event_ts", "HH:mm:ss"), "app_id", "environment", "status_code",
               "response_time_ms", "endpoint", "region", "error_code")
sig = e.groupBy("event_date").agg(F.sum(h).alias("sig"))
print("  jours :", sig.count(), " contenus distincts :", sig.select("sig").distinct().count())
s.stop()
