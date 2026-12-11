#!/usr/bin/env bash
# Crée les tables HBase, les charge avec ImportTsv depuis processed/hbase_export,
# puis lance la démonstration des accès rapides.
#
# Usage : ./scripts/30_hbase.sh [racine_hdfs] [namespace]
#   ./scripts/30_hbase.sh /user/hadoop/datalake dora
set -euo pipefail

PROJET="$(cd "$(dirname "$0")/.." && pwd)"
BASE="${1:-/user/$(whoami)/datalake}"
export DORA_NS="${2:-dora}"
EXPORT="$BASE/processed/hbase_export"

hdfs dfs -test -d "$EXPORT" || { echo "ERREUR : $EXPORT introuvable (lancer le pipeline d'abord)"; exit 1; }

mkdir -p "$PROJET/logs"
SORTIE="$PROJET/logs/hbase_$(date -u +%Y%m%dT%H%M%SZ).txt"

echo ">>> Création des tables (namespace $DORA_NS)"
hbase shell -n "$PROJET/hbase/01_creer_tables.rb" 2>&1 | grep -v "^SLF4J" | tee "$SORTIE"

# ImportTsv : un job MapReduce qui lit le TSV et écrit les cellules.
# 1re colonne = RowKey (HBASE_ROW_KEY), puis famille:qualificatif dans l'ordre du fichier.
charger() {   # $1 = table, $2 = colonnes
    echo ">>> ImportTsv $DORA_NS:$1" | tee -a "$SORTIE"
    hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
        -Dimporttsv.separator=$'\t' \
        -Dimporttsv.columns="HBASE_ROW_KEY,$2" \
        "$DORA_NS:$1" "$EXPORT/$1" > "$PROJET/logs/importtsv_$1.log" 2>&1 \
      || { echo "ÉCHEC ImportTsv $1 : voir logs/importtsv_$1.log"; tail -20 "$PROJET/logs/importtsv_$1.log"; exit 1; }
}

charger incidents \
  "i:app_id,i:team_id,i:event_date,i:rule,i:observed_rate,i:threshold,i:events,i:severity,i:active_deployment_id"
charger app_status \
  "s:app_name,s:team_id,s:criticality,s:status,s:last_event_ts,s:last_status_code,s:last_response_ms,s:active_deployment_id,s:active_build_version,s:last_day_error_rate_5xx,s:last_day_sla_breach_rate,s:incidents_total,s:last_incident_date"
charger events_by_request \
  "e:request_id,e:event_ts,e:event_date,e:app_id,e:environment,e:endpoint,e:status_code,e:response_time_ms,e:error_code,e:trace_id,e:active_deployment_id,e:event_id"
charger sla_breaches_recent \
  "b:event_ts,b:event_date,b:endpoint,b:response_time_ms,b:sla_ms_applied,b:request_id"

echo ">>> Démonstration des accès rapides" | tee -a "$SORTIE"
hbase shell -n "$PROJET/hbase/02_demo.rb" 2>&1 | grep -v "^SLF4J" | tee -a "$SORTIE"
echo "Résultats enregistrés dans $SORTIE"
