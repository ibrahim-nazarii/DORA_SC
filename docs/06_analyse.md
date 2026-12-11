# 06 – Analyse : indicateurs observés et interprétation technique

Sources des chiffres :
- les sorties du pipeline (`processed/`, `audit/`, exécution `run_id=20261205T112548Z`) ;
- les requêtes Hive `hive/02_requetes.sql` (Q1 à Q9) ;
- le script `spark/analyse/analyser_indicateurs.py`, qui reproduit tous les chiffres de ce document.

Périmètre : 900 000 événements, du 01/12/2025 au 28/02/2026 (90 jours), 12 applications, 6 équipes.
Sauf mention contraire, les indicateurs portent sur la **production** (675 101 événements).

---

## 1. Synthèse

1. **Les données sont techniquement propres, mais pas toutes fiables.** Il y a 0 rejet. En revanche, `deployment_id` est faux dans 48 % des lignes, et `error_code` est vide ou tiré au hasard. Les indicateurs reposent donc sur des colonnes vérifiées et recalculées : le code HTTP, le temps de réponse, le SLA du contrat et le déploiement réellement actif.
2. **Aucune application ne tient son objectif de disponibilité.** La disponibilité observée est de 91,6 à 92,4 %, pour un objectif de 99 à 99,5 %. Le budget d'erreur est consommé **7,6 à 16,6 fois**. Les applications critiques sont les plus loin de leur cible, parce que leur objectif est le plus strict.
3. **Les SLA de temps de réponse sont fixés trop bas par rapport à la latence réelle.** La médiane vaut environ 0,8 fois le SLA, et le p95 environ 3,2 fois. Environ 30 % des appels dépassent le SLA, quelle que soit l'application.
4. **Aucun facteur n'explique les erreurs** : ni l'application, ni l'heure, ni le jour, ni le canal, ni la dépendance, ni la région, ni les déploiements, ni l'environnement. Les écarts restent dans le bruit statistique.
5. **Les 55 incidents sont des fluctuations aléatoires** qui franchissent un seuil. La variabilité journalière est exactement celle du hasard pur (écart-type observé 1,06 point, contre 1,08 point théorique). Et comme les jours sont recopiés, les 55 incidents ne correspondent qu'à **20 situations distinctes**.
6. **Conclusion** : la chaîne technique est validée (contrôles, enrichissement, indicateurs, incidents, accès rapides). Mais ce jeu de données **généré** ne permet pas de conclusion métier sur la fiabilité relative des applications ou des équipes.

---

## 2. Qualité des données

| Contrôle | Résultat | Interprétation |
|---|---:|---|
| Lignes lues / valides / rejetées | 900 000 / 900 000 / 0 | aucune valeur vide, illisible ou impossible ; référentiels cohérents |
| `flag_deployment_after_event` | 428 554 (47,6 %) | le log cite un déploiement **futur** (tout décembre et le début de janvier). On recalcule donc le déploiement actif |
| `flag_missing_error_code` | 89 761 (10,0 %) | une erreur WARN ou ERROR sur deux n'a pas de code détaillé |
| `flag_error_code_mismatch` | 50 121 (5,6 %) | code contradictoire avec le statut HTTP (`VALIDATION_ERROR` sur un 503, `HTTP_500` sur un 401) : `error_code` est aléatoire |
| `flag_region_mismatch` | 599 894 (66,7 %) | 2/3 exactement, ce qui correspond à une région tirée au hasard parmi 3 |
| `flag_sla_mismatch`, `team`, `service`, `deployment_unknown` | 0 | contrôles de cohérence : notre recalcul du SLA concorde avec le log ; équipes et services conformes |
| Contenus journaliers distincts | **31 pour 90 jours** | jours recopiés (01/12 = 01/01 = 11/01 = 01/02), seuls les identifiants et la date changent. Invisible pour un contrôle d'`event_id` |

**Conséquences pour l'analyse :**
- une erreur se définit par le code HTTP (5xx), pas par `error_code` ni par `severity` ;
- les comparaisons dans le temps (tendances mensuelles, avant / après) portent en réalité sur les mêmes journées rejouées ;
- `region`, `channel`, `user_type`, `event_type`, `dependency` et `bytes_*` sont distribués uniformément (un quart, un tiers ou un sixième chacun) et n'apportent aucune information.

---

## 3. Disponibilité : objectif contre réalité

Disponibilité observée = 100 % − taux de 5xx (les 4xx sont des erreurs du demandeur).
Budget d'erreur = 100 % − objectif. Consommation = taux de 5xx ÷ budget.

| Application | Criticité | Objectif | Disponibilité observée | Budget d'erreur | Consommé |
|---|---|---:|---:|---:|---:|
| payment-api | critical | 99,5 % | 91,72 % | 0,5 % | **16,6 ×** |
| risk-engine | critical | 99,5 % | 91,98 % | 0,5 % | **16,0 ×** |
| auth-service | critical | 99,5 % | 92,07 % | 0,5 % | **15,9 ×** |
| ticketing-api | medium | 99,0 % | 91,60 % | 1,0 % | 8,4 × |
| billing-worker | high | 99,0 % | 91,92 % | 1,0 % | 8,1 × |
| datalake-ingest | high | 99,0 % | 91,92 % | 1,0 % | 8,1 × |
| fraud-detector | high | 99,0 % | 92,00 % | 1,0 % | 8,0 × |
| notification-api | medium | 99,0 % | 92,08 % | 1,0 % | 7,9 × |
| crm-sync | low | 99,0 % | 92,21 % | 1,0 % | 7,8 × |
| metrics-api | medium | 99,0 % | 92,25 % | 1,0 % | 7,8 × |
| identity-portal | medium | 99,0 % | 92,32 % | 1,0 % | 7,7 × |
| mobile-backend | high | 99,0 % | 92,44 % | 1,0 % | 7,6 × |

**Interprétation.** Toutes les applications ont le **même** taux de 5xx (environ 8 %). L'écart de consommation vient **uniquement de l'objectif** : les applications critiques, à 99,5 %, ont un budget deux fois plus petit, donc une consommation deux fois plus forte.

Dans un contexte DORA réel, ce serait une alerte majeure : toutes les applications seraient hors objectif en permanence. Ici, c'est le signe d'un générateur qui ignore les contrats.

---

## 4. Latence et SLA de temps de réponse

| Application | SLA (ms) | p50 / SLA | p95 / SLA | p99 / SLA | Dépassements |
|---|---:|---:|---:|---:|---:|
| auth-service, payment-api, risk-engine | 250 | 0,78 à 0,79 | 3,18 à 3,32 | 5,1 à 5,3 | 29,6 à 30,0 % |
| billing-worker, datalake-ingest, fraud-detector, mobile-backend | 500 | 0,79 | 3,08 à 3,35 | 5,2 à 5,3 | 29,5 à 30,2 % |
| identity-portal, metrics-api, notification-api, ticketing-api | 900 | 0,78 à 0,79 | 3,14 à 3,28 | 5,2 à 5,3 | 29,1 à 30,0 % |
| crm-sync | 1 500 | 0,79 | 3,22 | 5,26 | 29,9 % |

**Interprétation.**
- Les temps de réponse sont générés **proportionnellement au SLA** de chaque application : les ratios sont identiques partout. Le temps moyen est donc environ égal au SLA, et le SLA se situe vers le 70ᵉ percentile.
- Avec 30 % de dépassements structurels, un SLA défini ainsi n'est **pas un objectif atteignable**. Dans la réalité, un SLA est fixé au-dessus du p95 ou du p99 observé.
- La **queue de distribution est longue** (le p99 vaut environ 5 fois le SLA) : les pires appels de crm-sync dépassent 9 secondes (Q3). C'est l'application au SLA le plus élevé qui a les plus gros dépassements **en millisecondes**, pas la plus « lente » relativement à son contrat.

---

## 5. Incidents

| Indicateur | Valeur |
|---|---:|
| Lignes d'incident (une par règle déclenchée) | 55 (20 R1 + 35 R2) |
| Jours-application concernés | 52 sur 1 080, soit 4,8 % |
| Situations distinctes (sans les jours recopiés) | **20** |
| Sévérité | 9 critiques, 26 majeurs, 20 mineurs |
| Par mois | décembre 20, janvier 17, février 18 |
| Par application | de 0 (auth-service, identity-portal) à 11 (fraud-detector) |
| Par équipe | Mobile 14, Risk 13, Payments 11, Data 9, Support 8, Identity 0 |

### Les incidents viennent du hasard
Sur un jour, une application a environ 625 appels en prod. Si chaque appel échoue indépendamment avec une probabilité p, le taux journalier varie avec un écart-type de √(p(1−p)/n) :

| | Taux moyen | Écart-type observé | Écart-type théorique (hasard pur) |
|---|---:|---:|---:|
| 5xx | 7,96 % | 1,06 point | 1,08 point |
| Dépassement SLA | 29,73 % | 1,80 point | 1,83 point |

La variabilité observée est **exactement** celle du hasard : il n'y a aucune vraie dégradation, aucun « mauvais jour » au sens métier.

Les seuils R1 (10 %) et R2 (33 %) sont à environ 1,8 écart-type de la moyenne. Ils sont donc franchis par environ 5 % des jours, **par simple fluctuation**.

### Le nombre d'incidents par application n'a pas de sens
- fraud-detector (11) et auth-service (0) ont le même taux moyen de 5xx (8,0 % contre 7,9 %).
- L'écart vient du hasard, puis il est **amplifié par la recopie des jours** : un jour qui franchit le seuil est rejoué jusqu'à 4 fois, ce qui fait 4 incidents.
- Les incidents par équipe ne sont pas liés au budget (Identity, 980 k€, 0 incident ; Mobile, 860 k€, 14 incidents) : la taille de l'échantillon et le bruit ne permettent aucune corrélation.

### Sur des données réelles
La même méthode (seuil au-dessus du bruit, volume minimal, prod seulement, sévérité selon la criticité) est pertinente. Mais les seuils doivent être **calibrés par application**, sur l'historique réel. Et un incident devrait idéalement être confirmé sur plusieurs jours consécutifs ou sur un écart nettement plus grand (par exemple 3 écarts-types) pour éviter la fatigue d'alerte.

---

## 6. Facteurs testés sans effet

Écart entre le groupe le plus bas et le plus haut (prod) :

| Facteur | Groupes | 5xx | Dépassement SLA |
|---|---:|---|---|
| Jour de la semaine | 7 | 7,85 à 8,10 % | 29,66 à 29,79 % |
| Région | 3 | 7,84 à 8,03 % | 29,65 à 29,83 % |
| Canal | 4 | 7,84 à 8,11 % | 29,56 à 29,88 % |
| Type d'utilisateur | 4 | 7,83 à 8,07 % | 29,60 à 29,82 % |
| Type d'événement | 4 | 7,83 à 8,14 % | 29,55 à 29,94 % |
| Dépendance appelée | 6 | 7,80 à 8,09 % | 29,43 à 29,95 % |
| Nombre de nouvelles tentatives (`retry_count`) | 4 | 7,89 à 8,00 % | 29,45 à 29,96 % |
| Heure de la journée | 24 | 7,39 à 8,49 % | 28,93 à 30,41 % |
| Déploiement actif (application × version) | 49 | 7,02 à 8,76 % | 28,29 à 31,05 % |
| Environnement | 2 | prod 7,96 % / preprod 7,96 % | 29,73 / 29,53 % |

**Interprétation.**
- Les écarts sont plus grands quand les groupes sont plus petits (24 heures, 49 couples application × version). C'est la signature du bruit, pas d'un effet.
- **Déploiements** : aucune version ne dégrade ni n'améliore le service (Q7 : de 7,93 à 7,99 % selon la vague). Les vagues 001 et 003 sont même identiques, car leurs jours sont des copies.
- **`retry_count`** : dans la réalité, les nouvelles tentatives suivent un échec. Ici, elles sont indépendantes des erreurs, ce qui confirme une génération colonne par colonne.
- **Preprod = prod** : une préproduction réelle a un profil différent (plus d'erreurs, moins de trafic). Ici, elle ne détecte rien en amont.

---

## 7. Interprétation technique (performance de la chaîne)

| Mesure | Valeur | Ce que ça montre |
|---|---:|---|
| Raw CSV contre `events_enriched` Parquet + Snappy | 292,7 Mo → 76,5 Mo (÷ 3,8) | format colonne compressé, alors qu'il contient 57 colonnes contre 30 |
| Fichiers de `events_enriched` | 90 (1 par jour, ~880 Ko) | `repartition("event_date")` : pas d'explosion de petits fichiers (sans lui, jusqu'à 8 × 90 = 720) |
| Lecture des drapeaux (stage 37 de Spark) | 1,4 Mo lus sur 76,5 Mo | le Parquet ne lit que les colonnes utiles |
| Pipeline complet (Docker, 2 vCores, 2 Go YARN) | 132 s, 64 stages, 24 évités grâce au cache | lecture du CSV 8 s, brassage pour les doublons 14 s, écriture 31 s |
| Relance d'un jour (`--process-date`) | une seule partition réécrite | `partitionOverwriteMode=dynamic` |
| Hive, filtre sur la partition | 1 partition lue contre 90 | *partition pruning* (`EXPLAIN DEPENDENCY`, Q5) |
| Hive, une requête | plusieurs dizaines de secondes | un job MapReduce par requête : Hive sert à l'analyse, pas à l'accès immédiat |
| HBase, `get` et `scan` par préfixe | 0,01 à 0,04 s | accès direct par la RowKey |
| HBase, `events_by_request` | 10 régions, 6 920 à 7 331 lignes chacune | la clé renversée répartit les écritures sans hotspot |

---

## 8. Limites et recommandations

| Limite | Effet | Recommandation |
|---|---|---|
| Données générées uniformément | pas de différence réelle entre applications ou équipes | présenter les résultats comme une validation de la chaîne, pas comme un diagnostic |
| Jours recopiés (31 contenus pour 90 jours) | tendances et comparaisons dans le temps sans valeur ; incidents multipliés | contrôle d'empreinte journalière conservé dans l'audit ; sur une source réelle, alerter et bloquer l'ingestion d'un jour identique à un autre |
| `deployment_id` du log faux | analyse par version impossible avec la source | déploiement actif recalculé par intervalle de validité |
| `error_code` aléatoire et incomplet | pas d'analyse des causes d'erreur | s'appuyer sur le code HTTP ; demander une correction à la source |
| Référentiel SLA non historisé | on suppose que le contrat actuel valait sur toute la période (vérifié : 0 écart avec le log) | ajouter `valid_from` / `valid_to` et faire une jointure par intervalle, comme pour les déploiements |
| Seuils d'incident uniques | sensibles au bruit (5 % des jours franchis par hasard) | calibrer par application sur l'historique ; exiger plusieurs jours ou 3 écarts-types |
| Doublons d'`event_id` contrôlés dans le périmètre d'une exécution | une relance par date ne détecte pas un doublon situé dans un autre jour | contrôle global périodique sur `events_enriched` |
| Docker mono-nœud | réplication 1, un seul RegionServer, parallélisme de 2 tâches | validation sur le cluster (3 workers, réplication 3) |
