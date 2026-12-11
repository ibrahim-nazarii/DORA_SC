# 03 – Partitionnement, fichiers et performance

## Partitionnement HDFS (dossiers)

| Données | Partition | Justification |
|---|---|---|
| `raw/application_logs` | `year/month/day` (fourni) | conservé tel quel ; Hive le déclare avec `MSCK REPAIR` ; un retraitement par date ne lit qu'un dossier |
| `processed/events_enriched` | `event_date` | filtre le plus fréquent (période) ; *partition pruning* : 1 dossier lu sur 90 (`EXPLAIN DEPENDENCY`) ; relance d'un jour = réécriture d'un seul dossier |
| `processed/app_daily_metrics` | `event_month` | ~2 000 lignes : par jour, on aurait 90 fichiers de ~24 lignes ; par mois, 3 |
| `incidents`, `team_monthly_metrics`, `app_status` | aucune | 12 à 55 lignes : un seul fichier, découper n'apporte rien |
| `audit/*` | `run_id` | une exécution = un dossier, historique jamais réécrit |

Non retenu : partitionner `events_enriched` par `app_id` (12 × 90 = 1 080 dossiers d'environ 625 lignes,
donc des fichiers minuscules), ou par mois (relance d'un jour impossible sans réécrire le mois).

**Compromis assumé** : 10 000 lignes par jour donnent des fichiers d'environ 880 Ko, petits face à un bloc de
128 Mo. Le jour reste la bonne granularité pour les requêtes et les relances ; sur un volume réel
(au moins 50 000 événements par jour sur le cluster, ou des millions en production), la taille des fichiers augmente en proportion.

## Nombre de fichiers

| Mécanisme | Effet |
|---|---|
| `repartition("event_date")` avant l'écriture | toutes les lignes d'un jour dans la même tâche, donc **1 fichier par jour** (90 au lieu de jusqu'à 8 × 90 = 720) tout en gardant 8 tâches parallèles |
| `coalesce(1)` sur les petites tables | 1 fichier ; appliqué seulement sur des tables déjà agrégées (pas de perte de parallélisme en amont) |
| `repartition(1)` sur les rejets | 1 fichier par exécution, sans réduire en amont le calcul à une seule tâche |

## Format

**Parquet compressé en Snappy** :
- stockage en colonnes : une requête ne lit que ses colonnes (le comptage des drapeaux lit 1,4 Mo sur 76,5 Mo) ;
- types enregistrés dans le fichier ;
- 292,7 Mo de CSV deviennent 76,5 Mo ;
- lu nativement par Spark et Hive.

Snappy plutôt que gzip : plus rapide, et chaque bloc reste lisible par une tâche séparée.
ORC aurait été équivalent pour Hive ; Parquet est le format par défaut de Spark.
Exports HBase en TSV : le format attendu par ImportTsv (`emptyValue=""`, pour qu'une valeur vide ne soit pas chargée sous la forme `""`).

## Partitions Spark et réglages

| Réglage | Valeur | Raison |
|---|---|---|
| `spark.sql.shuffle.partitions` | 8 (paramètre) | le défaut de 200 crée des tâches minuscules sur 900 000 lignes et 2 vCores ; à augmenter sur le cluster |
| `spark.sql.sources.partitionOverwriteMode` | `dynamic` | une écriture ne remplace que les partitions présentes dans les données écrites (sans lui, relancer un jour effacerait les 89 autres) |
| `spark.sql.session.timeZone` | `UTC` | heures identiques sur le Docker et sur le cluster |
| Jointures avec les référentiels | `broadcast` | les 6 référentiels (≤ 48 lignes) sont copiés sur chaque executor : pas de brassage des 900 000 logs |
| `.cache()` | contrôles, `events_enriched` relu, métriques | réutilisés plusieurs fois ; 24 stages évités lors de l'exécution |

Lecture : Spark regroupe les 90 CSV (~3,4 Mo chacun) en 5 partitions d'environ 60 Mo.

## Mesures (Docker : 1 nœud, YARN 2 Go / 2 vCores)

| Étape | Durée |
|---|---|
| Pipeline complet | 132 s (64 stages) |
| dont lecture des CSV | 8 s |
| dont brassage du dédoublonnage | 14 s |
| dont écriture de `events_enriched` | 31 s |
| Requête Hive | plusieurs dizaines de secondes (un job MapReduce par requête) |
| HBase `get` / `scan` par préfixe | 0,01 à 0,04 s |
