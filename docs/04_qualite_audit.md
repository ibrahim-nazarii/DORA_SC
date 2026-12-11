# 04 – Qualité des données et audit

## Principe : rejet ou drapeau

- **Rejet** : la ligne est **inutilisable** pour les indicateurs. Elle est écrite dans
  `audit/rejected_events/run_id=…/` avec ses valeurs **en texte d'origine** et **une** raison.
- **Drapeau** : la ligne est **utilisable** (code HTTP, temps, date, application valides), mais un champ
  secondaire est douteux. Elle reste dans `processed`, avec un booléen `flag_*`.

Exemple décisif : 428 554 lignes (47,6 %) citent un déploiement futur. Les rejeter supprimerait tout décembre
et fausserait tous les indicateurs, alors que leurs mesures sont correctes.

## Règles de rejet (`qualite.py`), dans l'ordre d'évaluation

Une ligne reçoit **la première raison qui échoue**. Le compte d'audit est donc exact
(somme des raisons = nombre de rejets), et c'est la cause principale qui est désignée, pas ses conséquences.

| # | Raison (`rejection_reason`) | Condition | Ce qu'elle protège |
|---|---|---|---|
| 1 | `champ_obligatoire_vide:<col>` | `event_id`, `event_ts`, `event_date`, `app_id`, `environment`, `status_code` ou `response_time_ms` vide | sans eux : pas de dédoublonnage, de partition, de jointure, de R1 ni de R2 |
| 2 | `conversion_impossible:<col>` | texte présent, mais conversion en int, timestamp, date ou booléen impossible | évite une perte silencieuse (NULL sans message) |
| 3 | `valeur_impossible:<col>` | temps < 0, statut hors de 100 à 599, heure hors de 0 à 23, environnement ∉ {prod, preprod}, octets ou tentatives < 0 | un 999 serait compté comme 5xx ; un temps négatif fausserait les moyennes |
| 4 | `date_incoherente:<détail>` | `event_date` ≠ jour de `event_ts`, `event_hour` ≠ heure de `event_ts`, `event_date` ≠ date du dossier | on ne saurait pas quelle valeur croire ; mauvaise partition |
| 5 | `application_inconnue` | `app_id` absent de `applications` | pas de SLA, d'équipe ni de criticité ; signal d'un référentiel incomplet |
| 6 | `doublon_event_id` | même `event_id` qu'une ligne valide plus ancienne | un double comptage gonflerait les taux ; la 1ʳᵉ occurrence valide est gardée |

Test (7 lignes fausses ajoutées au 15/01) : 7 rejets, chacun avec la raison attendue ; le jour a été réécrit seul.

## Drapeaux (`enrichissement.py`)

| Drapeau | Vrai quand | Données fournies | Famille |
|---|---|---:|---|
| `flag_deployment_after_event` | déploiement cité par le log postérieur à `event_ts` | 428 554 | défaut de la source |
| `flag_missing_error_code` | WARN ou ERROR sans `error_code` | 89 761 | défaut de la source |
| `flag_error_code_mismatch` | code « serveur » sur un statut < 500, `VALIDATION_ERROR` sur un ≥ 500, ou code sur un < 400 | 50 121 | défaut de la source |
| `flag_region_mismatch` | `region` ≠ `primary_region` | 599 894 | défaut de la source (région aléatoire) |
| `flag_sla_mismatch` | `is_sla_breach` du log ≠ recalcul avec le contrat | 0 | contrôle de cohérence |
| `flag_team_mismatch` | équipe du log ≠ référentiel | 0 | contrôle de cohérence |
| `flag_service_unknown` | (service, application, endpoint) absent de `services` | 0 | contrôle de cohérence |
| `flag_deployment_unknown` | déploiement cité absent du référentiel | 0 | contrôle de cohérence |

## Contrôle des jours recopiés

Empreinte de chaque jour : somme des hachages de (heure:minute:seconde, application, environnement, statut,
temps, endpoint, région, error_code), **sans identifiant ni date**. Résultat : **31 contenus distincts pour
90 jours** (01/12 = 01/01 = 11/01 = 01/02…). C'est invisible pour un contrôle d'`event_id`, puisque les UUID sont différents.
Les lignes sont conservées (aucune copie n'est « la vraie ») ; l'anomalie est signalée dans l'audit
(`jours_contenus_distincts`, `jours_copies_d_un_autre`) et un message `ATTENTION` est affiché.

## Résumé d'exécution et traçabilité

Chaque exécution a un `run_id` (horodatage UTC du lancement, par exemple `20261205T112548Z`) :

| Trace | Emplacement | Contenu |
|---|---|---|
| Ingestion | `audit/ingestion/ingestion_<UTC>.txt` | date, utilisateur, source, cible, fichiers et octets attendus et trouvés, statut |
| Résumé | `audit/run_summary/run_id=…/` (table Hive `audit_run_summary`) | statut, paramètres, lignes lues, valides, rejetées, écrites, contrôles, durée, id YARN |
| Contrôles | `audit/quality_checks/run_id=…/` (`audit_quality_checks`) | chaque raison de rejet, chaque drapeau, chaque volume de sortie |
| Rejets | `audit/rejected_events/run_id=…/` (`audit_rejected_events`) | lignes rejetées, en texte d'origine |
| Journaux | `audit/logs/pipeline_*.log`, `run_all_*.txt` | sortie complète de Spark et de la chaîne |
| Lien donnée → exécution | colonne `run_id` de `events_enriched` et `incidents` | quelle exécution a produit la ligne |

**Contrôles bloquants** (code de sortie 1, statut `KO`) :
- lignes lues = valides + rejetées (rien ne disparaît) ;
- lignes écrites (relues dans HDFS) = valides.

Exemple de requête d'audit :
```sql
SELECT e.event_date, e.run_id, s.statut, s.lignes_rejetees, s.seuil_5xx
FROM events_enriched e JOIN audit_run_summary s ON s.run_id = e.run_id
WHERE e.event_date = '2026-01-15' LIMIT 1;
```
Après une nouvelle exécution : `MSCK REPAIR TABLE audit_run_summary;` (de même pour les autres tables d'audit),
pour que Hive voie la nouvelle partition.
