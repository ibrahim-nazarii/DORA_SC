# 01 – Architecture

## Flux

```
datalake/ (fourni) ──00_charger──► HDFS raw/ + reference/   (copie vérifiée à l'octet, jamais écrasée)
                                        │
                     10_lancer_pipeline (spark-submit sur YARN)
                                        │
  Étape 1 (tout ou un jour)  lecture → typage → rejets → enrichissement
                             ├─► processed/events_enriched/event_date=…/   Parquet, 1 fichier par jour
                             └─► audit/rejected_events/run_id=…/
  Étape 2 (toujours tout)    indicateurs → incidents → statut → exports HBase
                             ├─► processed/app_daily_metrics/event_month=…/
                             ├─► processed/incidents, team_monthly_metrics, app_status
                             └─► processed/hbase_export/<4 tables>/   TSV
  Audit                      ├─► audit/run_summary/run_id=…/, audit/quality_checks/run_id=…/
                             └─► audit/logs/ (journal de chaque exécution)
                                        │
            20_hive ─► Hive dora_projet : 15 tables EXTERNES posées sur raw, reference, processed, audit
            30_hbase ─► ImportTsv ─► HBase dora:* : 4 tables d'accès rapide
```

## Zones HDFS (`/user/<identifiant>/datalake`)

| Zone | Contenu | Écrit par | Règle |
|---|---|---|---|
| `raw/application_logs/year=/month=/day=/` | 90 CSV, 10 000 lignes par jour | chargement initial | **jamais modifiée** : source de vérité, permet de tout recalculer |
| `reference/<6 référentiels>/` | applications, teams, team_budgets, services, sla_contracts, deployments | chargement initial | lue par Spark et Hive |
| `processed/` | résultats typés et enrichis (Parquet), exports HBase (TSV) | Spark | **remplacée** à chaque exécution (une seule version : la plus récente) |
| `audit/` | ingestion, rejets, résumés, contrôles, journaux | chargement, Spark, scripts | **historique cumulé** : un dossier par `run_id`, jamais réécrit |

## Rôle de chaque composant

| Composant | Rôle dans le projet | Pourquoi lui |
|---|---|---|
| **HDFS** | stockage des 4 zones | stockage distribué et répliqué ; partitions = dossiers |
| **YARN** | allocation des ressources (Spark, jobs MapReduce de Hive et d'ImportTsv) | gestionnaire du cluster |
| **Spark** | tout le calcul : contrôles, jointures, agrégations, incidents, audit | un seul programme, données intermédiaires en mémoire (au lieu d'une suite de jobs MapReduce) |
| **Hive** | catalogue (metastore) et couche SQL d'analyse | interroger en SQL sans dupliquer les données (tables externes) |
| **HBase** | accès en millisecondes par clé | consultations ciblées (support, astreinte, tableau de bord) qu'Hive ne sert pas assez vite |

## Organisation du code Spark

| Fichier | Responsabilité |
|---|---|
| `jobs/dora_pipeline.py` | paramètres, session Spark, enchaînement des étapes, contrôles finaux, code de sortie |
| `src/dora/config.py` | colonnes, schémas, champs obligatoires, seuils (toutes les règles au même endroit) |
| `src/dora/lecture.py` | lecture de raw (tout ou un jour) et des référentiels (schéma imposé, FAILFAST) |
| `src/dora/qualite.py` | typage, règles de rejet (une raison par ligne), dédoublonnage |
| `src/dora/enrichissement.py` | jointures broadcast, colonnes calculées, déploiement actif, drapeaux |
| `src/dora/indicateurs.py` | métriques jour × application, équipe × mois, statut, empreintes journalières |
| `src/dora/incidents.py` | règles R1 et R2 |
| `src/dora/exports_hbase.py` | fichiers TSV dont la 1ʳᵉ colonne est la RowKey |
| `src/dora/audit.py` | comptage des drapeaux, lignes de contrôle, affichage du résumé |

Le paquet `dora` est envoyé aux executors sous forme de zip (`--py-files`), construit par le script de lancement.

## Paramètres

| Paramètre | Défaut | Rôle |
|---|---|---|
| `--base-path` | (obligatoire) | racine HDFS du datalake (Docker : `/user/hadoop/datalake`, cluster : `/user/<compte>/datalake`) |
| `--process-date` | tout | retraiter un seul jour (seule sa partition est réécrite) |
| `--seuil-5xx` / `--seuil-sla` / `--volume-min` | 0,10 / 0,33 / 100 | règles d'incident |
| `--jours-sla-recents` | 7 | fenêtre de la table HBase des dépassements récents |
| `--shuffle-partitions` | 8 | partitions après un brassage (adapté au volume ; à augmenter sur le cluster) |

## Exécution sur le cluster

| Point | Docker | Cluster (gateway `efrei.big-data-ing.fr`) |
|---|---|---|
| Machines | 1 (tous les services) | gateway + master + 5 workers (DataNode, NodeManager, RegionServer), réseau privé `10.42.0.0/24` |
| Ressources YARN | 2 Go, 2 vCores | 74 Go, 15 vCores ; conteneur max 10 Go / 3 vCores ; file `students` |
| Réplication HDFS | 1 | 3 |
| Base Hive / namespace HBase | `dora_projet` / `dora` | `dora_<identifiant>` (cluster partagé : une par étudiant) |
| Quota | — | 5 Go (réplication comprise), 50 000 fichiers |
| Pipeline Spark | 134 s | 92 s (2 executors de 1 Go) |

**Adresse du driver.** En mode `client`, le driver tourne sur la gateway et les workers doivent le joindre.
La gateway a une adresse publique (78.232.32.36) et une adresse privée (10.42.0.11). Par défaut, Spark annonçait
l'adresse publique, filtrée pour les connexions entrantes : l'ApplicationMaster ne pouvait pas s'enregistrer
(« Initial job has not accepted any resources », puis `RpcTimeoutException … 78.232.32.36 … 120 seconds`).
`10_lancer_pipeline.sh` détecte donc l'adresse du réseau privé (préfixe `10.42.`, modifiable par
`PRIVATE_NET_PREFIX`, ou imposée par `DRIVER_HOST`) et ajoute `--conf spark.driver.host=<ip privée>`.
Sur Docker, aucune adresse ne correspond : rien n'est ajouté.

**Régions HBase.** Sur le cluster, les 10 régions de `events_by_request` sont réparties entre les 5 RegionServers
(10.42.0.21 à 10.42.0.25), avec 6 920 à 7 331 lignes chacune : la clé renversée répartit réellement la charge.
