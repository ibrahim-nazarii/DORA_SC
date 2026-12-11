# Projet DORA – Industrialisation d'une chaîne Big Data (HDFS, Spark, Hive, HBase)

Chaîne de traitement des logs applicatifs d'une banque, pour le suivi de la résilience opérationnelle
(règlement DORA) : contrôle qualité, enrichissement, indicateurs, détection d'incidents, exposition SQL (Hive)
et accès rapides (HBase). Tout est reproductible, paramétré et tracé dans une zone d'audit.

## Relancer le projet

Prérequis : un environnement Hadoop avec HDFS, YARN, Spark 3.5, Hive (HiveServer2) et HBase
(le conteneur Docker du cours, ou la gateway du cluster), et le dossier `datalake/` fourni.

```bash
# Docker (dans le conteneur, utilisateur hadoop)
./scripts/run_all.sh ~/tp08_datalake                     # racine HDFS par défaut : /user/hadoop/datalake

# Cluster (sur la gateway) : base Hive et namespace HBase personnels (cluster partagé).
# L'adresse privée du driver (10.42.x) est détectée automatiquement (voir docs/01).
ID=$(whoami | tr '.-' '__')
HIVE_DB=dora_$ID SPARK_OPTS='--num-executors 2 --executor-cores 1 --executor-memory 1g' \
./scripts/run_all.sh ~/tp08_datalake /user/$USER/datalake dora_$ID
```

`run_all.sh` enchaîne les quatre étapes ci-dessous et archive son journal dans `audit/logs/`
(mesuré avec `SANS_REQUETES=1`, code de sortie 0 : 258 s sur Docker, 215 s sur le cluster, chargement non compris).
Chaque étape peut aussi être lancée seule :

| Étape | Script | Effet | Durée (Docker) |
|---|---|---|---|
| 1. Chargement | `scripts/00_charger_datalake.sh <local> [hdfs]` | copie `raw/` et `reference/` dans HDFS, vérifie les octets, trace dans `audit/ingestion/`. Refuse d'écraser `raw` | < 1 min |
| 2. Spark | `scripts/10_lancer_pipeline.sh [hdfs] [AAAA-MM-JJ] [options spark]` | qualité, enrichissement, indicateurs, incidents, exports HBase, audit. Avec une date : retraite ce seul jour | ~2 min 15 (134 s) |
| 3. Hive | `scripts/20_hive.sh [hdfs] [tables\|requetes\|tout]` | base `dora_projet`, 15 tables externes, requêtes Q0 à Q9 | ~10 s (tables) + plusieurs minutes (requêtes : un job par requête) |
| 4. HBase | `scripts/30_hbase.sh [hdfs] [namespace]` | 4 tables, chargement ImportTsv, démonstration des accès | ~1 min 45 |
| Analyse | `spark-submit --master yarn [--conf spark.driver.host=<ip privée>] spark/analyse/analyser_indicateurs.py --base-path <hdfs>` | recalcule les chiffres de `docs/06_analyse.md` (lecture seule) | ~1 min |

Code de sortie : `0` = succès. Toute erreur arrête la chaîne (`set -euo pipefail`). Le pipeline Spark
sort avec `1` si un contrôle de cohérence échoue (lignes lues ≠ valides + rejetées, ou écrites ≠ valides).

Après un `docker cp` du projet depuis le PC :
`docker exec -u root tp-hadoop chown -R hadoop:hadoop /home/hadoop/projet-dora`.

## Arborescence

```
projet-dora/
├── scripts/            00 chargement · 10 Spark · 20 Hive · 30 HBase · run_all
├── spark/
│   ├── jobs/dora_pipeline.py        point d'entrée du pipeline (orchestration + audit)
│   ├── src/dora/                    modules : config, lecture, qualite, enrichissement,
│   │                                indicateurs, incidents, exports_hbase, audit
│   ├── exploration/explorer_donnees.py   phase 1 : profilage (lecture seule)
│   └── analyse/analyser_indicateurs.py   phase 6 : indicateurs d'analyse (lecture seule)
├── hive/               01_creer_tables.sql · 02_requetes.sql
├── hbase/              01_creer_tables.rb · 02_demo.rb
└── docs/               documentation (ci-dessous) + aide-mémoire des commandes
```

## Documentation

| Document | Contenu |
|---|---|
| [`docs/01_architecture.md`](docs/01_architecture.md) | flux, zones HDFS, rôle de chaque composant, chemins produits |
| [`docs/02_schemas.md`](docs/02_schemas.md) | schémas : colonnes, types, champs obligatoires, colonnes calculées |
| [`docs/03_partitionnement_performance.md`](docs/03_partitionnement_performance.md) | partitionnement, nombre de fichiers, format, partitions Spark |
| [`docs/04_qualite_audit.md`](docs/04_qualite_audit.md) | règles de rejet, drapeaux, résumé d'exécution, traçabilité |
| [`docs/05_hive_hbase.md`](docs/05_hive_hbase.md) | tables Hive et requêtes ; modèle HBase (accès, RowKey, familles, limites) |
| [`docs/06_analyse.md`](docs/06_analyse.md) | indicateurs observés et interprétation technique |
| [`docs/07_demonstration.md`](docs/07_demonstration.md) | scénario de la démonstration (10 minutes) |
| [`docs/aide_memoire_commandes.md`](docs/aide_memoire_commandes.md) | commandes utiles (ressources, tailles, UIs, HDFS, Hive, HBase) |

## Résultats de référence (Docker, données fournies)

900 000 événements lus, 0 rejeté, 900 000 écrits · 90 fichiers Parquet (76,5 Mo, contre 292,7 Mo de CSV) ·
2 160 lignes de métriques · 55 incidents (20 R1 + 35 R2) · HBase : 55 / 12 / 71 619 / 15 666 lignes ·
anomalies de la source détectées : déploiements futurs (47,6 %), `error_code` incohérent,
**jours recopiés (31 contenus distincts pour 90 jours)**.
