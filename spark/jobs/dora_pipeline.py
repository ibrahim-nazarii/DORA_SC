"""Pipeline DORA : raw + reference  ->  processed + audit.

Étape 1 (par date ou tout) : lecture, typage, rejets, enrichissement, écriture
                             de processed/events_enriched (partitions concernées).
Étape 2 (toujours tout)    : indicateurs, incidents, statut, exports HBase,
                             recalculés depuis processed/events_enriched complet.
Fin                        : résumé d'exécution + contrôles dans audit/.

Code de sortie 0 = succès, 1 = contrôle de cohérence en échec.

Usage :
  spark-submit --master yarn --deploy-mode client --py-files dora.zip \\
      spark/jobs/dora_pipeline.py --base-path /user/hadoop/datalake [--process-date 2026-01-15]
"""
import argparse
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from dora import config, lecture, qualite, enrichissement, indicateurs, incidents, \
    exports_hbase, audit


def parse_args():
    p = argparse.ArgumentParser(description="Pipeline DORA")
    p.add_argument("--base-path", required=True, help="racine du datalake dans HDFS")
    p.add_argument("--process-date", help="AAAA-MM-JJ : ne (re)traiter que ce jour")
    p.add_argument("--seuil-5xx", type=float, default=config.SEUIL_TAUX_5XX)
    p.add_argument("--seuil-sla", type=float, default=config.SEUIL_TAUX_SLA)
    p.add_argument("--volume-min", type=int, default=config.VOLUME_MIN)
    p.add_argument("--jours-sla-recents", type=int, default=config.JOURS_SLA_RECENTS)
    p.add_argument("--shuffle-partitions", type=int, default=8)
    a = p.parse_args()
    if a.process_date:
        datetime.strptime(a.process_date, "%Y-%m-%d")      # échoue si format faux
    return a


def main():
    a = parse_args()
    base = a.base_path.rstrip("/")
    debut = time.time()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    spark = (SparkSession.builder
             .appName(f"dora-pipeline-{run_id}")
             .config("spark.sql.shuffle.partitions", str(a.shuffle_partitions))
             # Relancer une date ne remplace QUE ses dossiers event_date=...
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             # Heures interprétées et écrites en UTC partout (Docker comme cluster)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    P = f"{base}/processed"
    A = f"{base}/audit"

    # ------------------------------------------------ ÉTAPE 1 : qualité + enrichissement
    refs = lecture.lire_references(spark, base)
    logs = lecture.lire_logs(spark, base, a.process_date)

    controle = qualite.controler(logs, refs["applications"]).cache()
    lus = controle.count()
    if lus == 0:
        print(f"ERREUR : aucune ligne lue dans {lecture.chemin_logs(base, a.process_date)}")
        sys.exit(1)
    raisons = {r["rejection_reason"]: r["count"]
               for r in controle.groupBy("rejection_reason").count().collect()}
    nb_valides = raisons.pop(None, 0)
    nb_rejetes = sum(raisons.values())
    dates = [r[0].isoformat() for r in
             controle.filter("rejection_reason IS NULL")
                     .select("t_event_date").distinct().collect()]

    (qualite.rejets(controle).repartition(1)
        .write.mode("overwrite").parquet(f"{A}/rejected_events/run_id={run_id}"))

    events_jour = enrichissement.enrichir(qualite.valides(controle), refs, run_id)
    (events_jour.repartition("event_date")            # 1 fichier par jour
        .write.mode("overwrite").partitionBy("event_date")
        .parquet(f"{P}/events_enriched"))
    controle.unpersist()

    # Relecture de ce qui vient d'être écrit : preuve que tout est bien arrivé
    ecrits = (spark.read.parquet(f"{P}/events_enriched")
              .filter(F.col("event_date").cast("string").isin(dates))
              .filter(F.col("run_id") == run_id))
    nb_ecrits, drapeaux = audit.compter_drapeaux(ecrits)

    # ------------------------------------------------ ÉTAPE 2 : indicateurs (tout)
    events = spark.read.parquet(f"{P}/events_enriched").cache()
    metriques = indicateurs.metriques_app_jour(events).cache()
    inc = incidents.detecter(metriques, a.seuil_5xx, a.seuil_sla, a.volume_min, run_id).cache()
    equipes = indicateurs.metriques_equipe_mois(metriques, inc, refs["team_budgets"])
    statut = indicateurs.statut_applications(events, metriques, inc)

    metriques.coalesce(1).write.mode("overwrite").partitionBy("event_month") \
        .parquet(f"{P}/app_daily_metrics")
    inc.coalesce(1).write.mode("overwrite").parquet(f"{P}/incidents")
    equipes.coalesce(1).write.mode("overwrite").parquet(f"{P}/team_monthly_metrics")
    statut.coalesce(1).write.mode("overwrite").parquet(f"{P}/app_status")

    exports = {
        "incidents": exports_hbase.incidents(inc),
        "app_status": exports_hbase.app_status(statut),
        "events_by_request": exports_hbase.events_by_request(events),
        "sla_breaches_recent": exports_hbase.sla_breaches_recent(events, a.jours_sla_recents),
    }
    nb_exports = {}
    for nom, df in exports.items():
        df = df.cache()
        nb_exports[f"hbase_export_{nom}"] = df.count()
        # emptyValue="" : une valeur vide s'écrit comme rien (et pas "" entre guillemets,
        # qu'ImportTsv chargerait tel quel dans HBase)
        df.coalesce(1).write.mode("overwrite").option("sep", "\t").option("emptyValue", "") \
          .csv(f"{P}/hbase_export/{nom}")
        df.unpersist()

    sig = indicateurs.signatures_jours(events).cache()
    nb_jours = sig.count()
    nb_profils = sig.select("signature").distinct().count()
    copies = (sig.groupBy("signature").agg(F.sort_array(F.collect_list("event_date")).alias("jours"))
                 .filter(F.size("jours") > 1).orderBy(F.col("jours")[0]))
    if nb_profils < nb_jours:
        print(f"\nATTENTION : {nb_jours} jours mais seulement {nb_profils} contenus distincts "
              "(jours identiques hors identifiants et date). Exemples :")
        for r in copies.limit(5).collect():
            print("   ", ", ".join(d.isoformat() for d in r["jours"]))

    sorties = {"events_enriched_total": events.count(),
               "jours_total": nb_jours,
               "jours_contenus_distincts": nb_profils,
               "jours_copies_d_un_autre": nb_jours - nb_profils,
               "app_daily_metrics": metriques.count(),
               "incidents": inc.count(),
               "incidents_R1": inc.filter("rule = 'R1'").count(),
               "incidents_R2": inc.filter("rule = 'R2'").count(),
               **nb_exports}

    # ------------------------------------------------ AUDIT
    conservation_ok = (lus == nb_valides + nb_rejetes)
    ecriture_ok = (nb_ecrits == nb_valides)
    statut_run = "OK" if (conservation_ok and ecriture_ok) else "KO"
    resume = {
        "statut": statut_run,
        "process_date": a.process_date or "TOUT",
        "base_path": base,
        "spark_version": spark.version,
        "yarn_application_id": spark.sparkContext.applicationId,
        "dates_traitees": len(dates),
        "lignes_lues": lus,
        "lignes_valides": nb_valides,
        "lignes_rejetees": nb_rejetes,
        "lignes_ecrites_events_enriched": nb_ecrits,
        "controle_lues_egal_valides_plus_rejetees": conservation_ok,
        "controle_ecrites_egal_valides": ecriture_ok,
        "seuil_5xx": a.seuil_5xx, "seuil_sla": a.seuil_sla, "volume_min": a.volume_min,
        "duree_s": round(time.time() - debut, 1),
    }
    controles = audit.lignes_controles(run_id, lus, raisons, nb_ecrits, drapeaux, sorties)
    print(f"\nrun_id = {run_id}")

    spark.createDataFrame([resume]).coalesce(1).write.mode("overwrite") \
        .parquet(f"{A}/run_summary/run_id={run_id}")
    spark.createDataFrame(controles, "run_id string, check_type string, check_name string, "
                                     "value long, pct double").drop("run_id") \
        .coalesce(1).write.mode("overwrite").parquet(f"{A}/quality_checks/run_id={run_id}")

    audit.afficher(resume, controles)
    spark.stop()
    sys.exit(0 if statut_run == "OK" else 1)


if __name__ == "__main__":
    main()
