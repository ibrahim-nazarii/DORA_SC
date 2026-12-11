"""Typage et règles de rejet.

Principe : on garde les colonnes TEXTE d'origine (pour écrire les rejets tels
qu'ils étaient dans raw) et on calcule à côté les versions typées (préfixe t_).
Chaque ligne reçoit au plus UNE raison de rejet : la première règle qui échoue.
"""

from pyspark.sql import functions as F, Window

from dora.config import (LOG_COLUMNS, INT_COLUMNS, MANDATORY_COLUMNS, ENVIRONMENTS,
                         TS_FORMAT)


def _vide(c):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")


def _premiere_raison(regles):
    """regles = [(condition, raison), ...] -> première raison vraie, sinon NULL."""
    return F.coalesce(*[F.when(cond, F.lit(raison)) for cond, raison in regles])


def typer(logs):
    t = logs
    for c in INT_COLUMNS:
        t = t.withColumn(f"t_{c}", F.trim(F.col(c)).cast("int"))
    return (t
            .withColumn("t_event_ts", F.to_timestamp(F.trim("event_ts"), TS_FORMAT))
            .withColumn("t_event_date", F.to_date(F.trim("event_date"), "yyyy-MM-dd"))
            .withColumn("t_is_sla_breach",
                        F.when(F.lower(F.trim("is_sla_breach")) == "true", True)
                         .when(F.lower(F.trim("is_sla_breach")) == "false", False)))


def controler(logs, apps):
    """Retourne le DataFrame complet avec la colonne rejection_reason (NULL = valide)."""
    t = typer(logs)

    # Application connue ? (référentiel minuscule -> broadcast, pas de shuffle)
    connues = apps.select("app_id").withColumn("_app_connue", F.lit(True))
    t = t.join(F.broadcast(connues), "app_id", "left")

    regles = []
    # 1. Champs obligatoires vides
    regles += [(_vide(c), f"champ_obligatoire_vide:{c}") for c in MANDATORY_COLUMNS]
    # 2. Valeur présente mais impossible à convertir
    regles += [(~_vide(c) & F.col(f"t_{c}").isNull(), f"conversion_impossible:{c}")
               for c in INT_COLUMNS]
    regles += [
        (~_vide("event_ts") & F.col("t_event_ts").isNull(), "conversion_impossible:event_ts"),
        (~_vide("event_date") & F.col("t_event_date").isNull(), "conversion_impossible:event_date"),
        (~_vide("is_sla_breach") & F.col("t_is_sla_breach").isNull(),
         "conversion_impossible:is_sla_breach"),
    ]
    # 3. Valeurs impossibles
    regles += [
        (F.col("t_response_time_ms") < 0, "valeur_impossible:response_time_ms"),
        (~F.col("t_status_code").between(100, 599), "valeur_impossible:status_code"),
        (~F.col("t_event_hour").between(0, 23), "valeur_impossible:event_hour"),
        (~F.col("environment").isin(ENVIRONMENTS), "valeur_impossible:environment"),
        (F.col("t_bytes_in") < 0, "valeur_impossible:bytes_in"),
        (F.col("t_bytes_out") < 0, "valeur_impossible:bytes_out"),
        (F.col("t_retry_count") < 0, "valeur_impossible:retry_count"),
    ]
    # 4. Dates incohérentes (la même info écrite plusieurs fois doit concorder)
    regles += [
        (F.col("t_event_date") != F.to_date("t_event_ts"), "date_incoherente:event_date_vs_event_ts"),
        (F.col("t_event_hour") != F.hour("t_event_ts"), "date_incoherente:event_hour_vs_event_ts"),
        (F.col("t_event_date") != F.col("partition_date"), "date_incoherente:event_date_vs_dossier"),
    ]
    # 5. Application inconnue du référentiel
    regles += [(F.col("_app_connue").isNull(), "application_inconnue")]

    t = t.withColumn("rejection_reason", _premiere_raison(regles))

    # 6. Doublons d'event_id : on garde la 1re occurrence VALIDE (la plus ancienne),
    #    les suivantes sont rejetées. Les lignes déjà rejetées passent en dernier.
    w = Window.partitionBy("event_id").orderBy(
        F.col("rejection_reason").isNull().desc(), "t_event_ts", "source_file")
    t = (t.withColumn("_rang", F.row_number().over(w))
          .withColumn("rejection_reason",
                      F.coalesce("rejection_reason",
                                 F.when(F.col("_rang") > 1, F.lit("doublon_event_id"))))
          .drop("_rang", "_app_connue"))
    return t


def rejets(controle):
    """Les lignes rejetées, avec leurs valeurs TEXTE d'origine (comme dans raw)."""
    return (controle.filter(F.col("rejection_reason").isNotNull())
            .select(*LOG_COLUMNS, "source_file", "rejection_reason",
                    F.col("partition_date").cast("string").alias("event_date_dossier")))


def valides(controle):
    """Les lignes valides, avec les colonnes typées (sans le préfixe t_)."""
    v = controle.filter(F.col("rejection_reason").isNull())
    remplacements = INT_COLUMNS + ["event_ts", "event_date", "is_sla_breach"]
    for c in remplacements:
        v = v.drop(c).withColumnRenamed(f"t_{c}", c)
    return v.drop("rejection_reason", "partition_date")
