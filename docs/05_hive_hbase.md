# 05 – Hive et HBase

# Partie 1 : Hive

## Base `dora_projet` : 15 tables EXTERNES (`hive/01_creer_tables.sql`)

`EXTERNAL` : Hive ne possède pas les fichiers. `DROP TABLE` n'efface que la définition dans le metastore
(raw doit être conservé ; processed appartient au pipeline). Chemins paramétrés (`${hivevar:base}`), script relançable.

| Tables | Emplacement | Format | Partitions |
|---|---|---|---|
| `raw_application_logs` | `raw/application_logs` | CSV (`skip.header.line.count=1`), colonnes **par position** | `year`, `month`, `day` (`MSCK REPAIR`) → 90 |
| `ref_applications`, `ref_teams`, `ref_team_budgets`, `ref_services`, `ref_sla_contracts`, `ref_deployments` | `reference/*` | CSV | — |
| `events_enriched` | `processed/events_enriched` | Parquet, colonnes **par nom** | `event_date` → 90 |
| `app_daily_metrics` | `processed/app_daily_metrics` | Parquet | `event_month` → 3 |
| `incidents`, `team_monthly_metrics`, `app_status` | `processed/*` | Parquet | — |
| `audit_rejected_events`, `audit_run_summary`, `audit_quality_checks` | `audit/*` | Parquet | `run_id` |

Types Hive alignés sur ceux écrits par Spark (schémas relus dans les fichiers Parquet).
`event_ts` de raw reste en `STRING` : le format `…T…` n'est pas lu par le type `TIMESTAMP` de Hive.

## Requêtes (`hive/02_requetes.sql`)

Réglages : `hive.input.format=HiveInputFormat` (un fichier par lecture : l'en-tête CSV est bien ignoré,
10 000 lignes par jour et non 10 001) ; `hive.auto.convert.join=false` (le *map join* automatique échoue
faute de mémoire en tâche locale sur le Docker).

| # | Question | Résultat obtenu |
|---|---|---|
| Q0 | Partitions Hive = dossiers HDFS | 90 partitions ; `DESCRIBE FORMATTED … PARTITION` : Location = `…/event_date=2026-01-15`, 1 fichier, 899 224 octets |
| Q1 | Volume par jour (brut et traité) | 10 000 par jour dans les deux tables ; environ 7 500 en prod, environ 800 en 5xx |
| Q2 | Applications les plus en erreur (prod, 5xx) | de 7,56 % à 8,40 % : écarts dans le bruit |
| Q3 | Dépassements de SLA, face au contrat | environ 30 % partout ; temps moyen ≈ SLA ; les 10 pires dépassements de la dernière semaine (7 partitions lues) |
| Q4 | Indicateurs par équipe, avec budget | 5xx 7,7 à 8,2 % ; incidents de 0 (Identity) à 14 (Mobile) ; critiques : Payments 7, Risk 2 |
| Q5 | Filtrée par partition contre non filtrée | `EXPLAIN DEPENDENCY` : **1 partition** (`event_date='2026-01-15'`) contre **90** (`app_id='payment-api'`) |
| Q6 | Incidents | 9 critiques, 26 majeurs, 20 mineurs ; payment-api : mêmes taux les jours recopiés |
| Q7 | Effet des déploiements (version recalculée) | 5xx de 7,93 à 7,99 % selon la vague : aucun effet |
| Q8 | Audit | une ligne par exécution ; table des rejets vide |
| Q9 | Jours recopiés | mêmes 28 groupes de jours identiques qu'avec Spark (une autre fonction de hachage) |

Hive transforme chaque requête qui lit des données en un job MapReduce sur YARN : c'est la couche d'**analyse**
(beaucoup de lignes, des agrégations), pas d'accès immédiat.

# Partie 2 : HBase

## Cas d'accès retenus

| Besoin | Utilisateur | Pourquoi pas Hive |
|---|---|---|
| Retrouver un incident, ou ceux d'une application sur une période | astreinte, audit DORA | réponse immédiate attendue |
| Connaître le dernier état d'une application | tableau de bord | lu en permanence, 12 lignes |
| Retrouver une requête en échec à partir de son `request_id` | support client | `request_id` n'est pas une partition : Hive lirait les 90 dossiers |
| Voir les derniers dépassements de SLA d'une application | astreinte | les plus récents d'abord, quelques lignes |

## Tables (`hbase/01_creer_tables.rb`, namespace paramétrable, `dora` par défaut)

| Table | RowKey | Famille | Lignes | Lecture |
|---|---|---|---:|---|
| `incidents` | `app_id#AAAA-MM-JJ#règle` | `i`, 1 version | 55 | `get` de la clé ; `scan` avec `ROWPREFIXFILTER => 'payment-api#2026-01'` |
| `app_status` | `app_id` | `s`, 5 versions | 12 | `get` |
| `events_by_request` | `request_id` **renversé** | `e`, 1 version ; **10 régions** prédécoupées (`SPLITS` 1 à 9) | 71 619 (5xx seulement) | `get 'req-…'.reverse` |
| `sla_breaches_recent` | `app_id#(9999999999 − epoch)#request_id` | `b`, 1 version | 15 666 (prod, 7 derniers jours des données) | `scan` préfixe `app_id#` + `LIMIT` |

### Justification des RowKey
- **`incidents`** : l'application en tête regroupe ses incidents ; la date les trie et permet un préfixe par mois ; la règle rend la clé unique (R1 et R2 le même jour). La date en tête aurait concentré les écritures d'un jour (*hotspot*) et empêché le scan par application.
- **`events_by_request`** : les `request_id` sont séquentiels (`req-20260115-00009317`), donc écrits tels quels ils iraient tous dans la même région. Renversée, la clé commence par le dernier chiffre du compteur (0 à 9, uniforme : 6 920 à 7 331 lignes par région, mesuré) et reste **recalculable** par le client (`.reverse`), contrairement à un sel aléatoire.
- **`sla_breaches_recent`** : le timestamp inversé (10 chiffres, complété par des zéros pour que l'ordre du texte soit celui des nombres) place les dépassements les plus récents en premier ; le `request_id` départage deux dépassements de la même seconde (sinon, la 2ᵉ écriture écraserait la 1ʳᵉ).
- **Familles** : une seule, d'une lettre, par table. Le nom de famille est répété dans chaque cellule stockée, et chaque famille a ses propres fichiers : plusieurs familles ne servent que si on lit leurs colonnes séparément.

### Pas de duplication massive
HBase reçoit **87 352 lignes** contre 900 000 événements : seulement ce qui sert un accès rapide (5xx, 7 jours récents, agrégats).
L'historique complet reste dans HDFS et Hive.

## Chargement (`scripts/30_hbase.sh`)
1. Les tables sont supprimées puis recréées : HBase reflète la dernière exécution du pipeline.
2. **ImportTsv** (job MapReduce sans reduce) charge `processed/hbase_export/<table>/` : 1ʳᵉ colonne = `HBASE_ROW_KEY`.
3. Démonstration (`hbase/02_demo.rb`) : comptages, `get`, `scan` par préfixe, `LIMIT`, `list_regions`. Réponses en 0,01 à 0,04 s.

## Liens vers HDFS, Hive et Spark
- Chaque table HBase est produite par `exports_hbase.py` à partir de `processed/` ; les TSV restent dans HDFS (trace de ce qui a été chargé).
- `events_by_request` contient `event_id` et `event_date` : on retrouve la ligne complète dans Hive (`events_enriched WHERE event_date = … AND event_id = …`, une seule partition lue).
- `incident_id` est identique dans HBase et dans la table Hive `incidents`.

## Limites du modèle
- Une table ne répond vite qu'à sa question : chercher par une autre colonne (sévérité, endpoint…) impose un `FILTER`, qui lit toute la table. Il faudrait une table supplémentaire.
- La clé renversée de `events_by_request` empêche un scan par période (« toutes les requêtes du 15 janvier ») : ce besoin relève de Hive.
- `sla_breaches_recent` : la « récence » est relative à la fin des données (28/02/2026), pas à la date du jour. En production, on utiliserait un TTL sur la famille (expiration automatique après 7 jours).
- `app_status` : l'historique de 5 versions est perdu à chaque recréation des tables. En production, on chargerait par incrément au lieu de recréer.
- Docker : un seul RegionServer. La répartition des régions ne prend tout son sens que sur le cluster (3 workers).
