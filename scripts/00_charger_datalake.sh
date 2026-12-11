#!/usr/bin/env bash
# Charge le datalake fourni (raw + reference) dans HDFS et vérifie la copie.
# Usage : ./00_charger_datalake.sh <dossier_datalake_local> [racine_hdfs]
set -euo pipefail

SOURCE="${1:?Usage : $0 <dossier_datalake_local> [racine_hdfs]}"
BASE="${2:-/user/$(whoami)/datalake}"

echo "Source locale : $SOURCE"
echo "Cible HDFS    : $BASE"

# 1. La source doit contenir les deux zones fournies
for zone in raw reference; do
  [ -d "$SOURCE/$zone" ] || { echo "ERREUR : $SOURCE/$zone introuvable"; exit 1; }
done

# 2. raw est intouchable : on refuse d'écraser un chargement existant
if hdfs dfs -test -d "$BASE/raw"; then
  echo "ERREUR : $BASE/raw existe déjà. raw ne doit jamais être écrasé."
  exit 1
fi

# 3. Création de la racine et des 4 zones, puis chargement
hdfs dfs -mkdir -p "$BASE"
hdfs dfs -put "$SOURCE/raw" "$SOURCE/reference" "$BASE/"
hdfs dfs -mkdir -p "$BASE/processed" "$BASE/audit/ingestion"

# 4. Vérification : nombre de fichiers et octets, local contre HDFS
status=OK
for zone in raw reference; do
  local_files=$(find "$SOURCE/$zone" -type f | wc -l)
  local_bytes=$(find "$SOURCE/$zone" -type f -printf '%s\n' | awk '{s+=$1} END {print s+0}')
  read -r _ hdfs_files hdfs_bytes _ < <(hdfs dfs -count "$BASE/$zone")
  echo "$zone : local $local_files fichiers / $local_bytes octets ; HDFS $hdfs_files fichiers / $hdfs_bytes octets"
  if [ "$local_files" != "$hdfs_files" ] || [ "$local_bytes" != "$hdfs_bytes" ]; then
    echo "ERREUR : écart sur $zone"; status=KO
  fi
done

# 5. Trace d'audit du chargement
manifest="/tmp/ingestion_$(date -u +%Y%m%dT%H%M%SZ).txt"
{
  echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "utilisateur=$(whoami)"
  echo "source=$SOURCE"
  echo "cible=$BASE"
  hdfs dfs -count "$BASE/raw" "$BASE/reference"
  echo "statut=$status"
} > "$manifest"
hdfs dfs -put "$manifest" "$BASE/audit/ingestion/"
echo "Trace écrite dans $BASE/audit/ingestion/$(basename "$manifest")"

[ "$status" = OK ] || exit 1
echo "Chargement terminé : $status"
