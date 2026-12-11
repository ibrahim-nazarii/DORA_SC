#!/usr/bin/env bash
# Lance le pipeline Spark DORA sur YARN et archive son journal dans audit/logs.
#
# Usage : ./scripts/10_lancer_pipeline.sh [racine_hdfs] [AAAA-MM-JJ] [options spark-submit...]
#   ./scripts/10_lancer_pipeline.sh                                   # tout, racine par défaut
#   ./scripts/10_lancer_pipeline.sh /user/hadoop/datalake 2026-01-15  # relancer un seul jour
# Sur le cluster, ajouter par ex. :
#   --conf spark.executor.instances=2 --conf spark.executor.cores=2 --conf spark.executor.memory=1g
set -euo pipefail

PROJET="$(cd "$(dirname "$0")/.." && pwd)"
BASE="${1:-/user/$(whoami)/datalake}"
DATE="${2:-}"
shift $(( $# > 2 ? 2 : $# ))           # le reste = options spark-submit supplémentaires

hdfs dfs -test -d "$BASE/raw" || { echo "ERREUR : $BASE/raw introuvable dans HDFS"; exit 1; }

# Le code Python du paquet dora est envoyé aux executors sous forme de zip
# (python3 -m zipfile : pas besoin que la commande zip soit installée)
( cd "$PROJET/spark/src" && find dora -name __pycache__ -prune -exec rm -rf {} + ; \
  rm -f ../dora.zip && python3 -m zipfile -c ../dora.zip dora )

# Cluster : le driver (mode client, sur la gateway) doit annoncer son adresse PRIVÉE,
# la seule que les workers peuvent joindre (l'adresse publique est filtrée).
# Détection automatique d'une adresse du réseau privé du cluster (10.42.x par défaut) ;
# DRIVER_HOST=<ip> pour l'imposer. Sur Docker (une seule machine), rien n'est ajouté.
DRIVER_HOST="${DRIVER_HOST:-$(hostname -I 2>/dev/null | tr ' ' '\n' | grep "^${PRIVATE_NET_PREFIX:-10.42.}" | head -1 || true)}"
OPTS_RESEAU=()
if [ -n "$DRIVER_HOST" ]; then
    OPTS_RESEAU=(--conf "spark.driver.host=$DRIVER_HOST")
    echo "Adresse du driver annoncée aux workers : $DRIVER_HOST"
fi

ARGS=(--base-path "$BASE")
[ -n "$DATE" ] && ARGS+=(--process-date "$DATE")

mkdir -p "$PROJET/logs"
LOG="$PROJET/logs/pipeline_$(date -u +%Y%m%dT%H%M%SZ).log"
echo "Journal complet : $LOG"

set +e
spark-submit --master yarn --deploy-mode client \
    --name dora-pipeline \
    --py-files "$PROJET/spark/dora.zip" \
    "${OPTS_RESEAU[@]}" "$@" \
    "$PROJET/spark/jobs/dora_pipeline.py" "${ARGS[@]}" > "$LOG" 2>&1
CODE=$?
set -e

# Le résumé (stdout du driver) est dans le journal : on l'affiche
# (on retire les lignes de journal Spark, qui commencent par une date AA/MM/JJ)
sed -n '/^ATTENTION\|^run_id = /,$p' "$LOG" | grep -vE '^[0-9]{2}/[0-9]{2}/[0-9]{2} ' || true

hdfs dfs -mkdir -p "$BASE/audit/logs"
hdfs dfs -put -f "$LOG" "$BASE/audit/logs/"

if [ $CODE -ne 0 ]; then
    echo "ÉCHEC du pipeline (code $CODE). Voir : $LOG"; tail -30 "$LOG"; exit $CODE
fi
echo "Pipeline OK. Journal archivé dans $BASE/audit/logs/$(basename "$LOG")"
