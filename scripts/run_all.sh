#!/usr/bin/env bash
# =============================================================================
# Projet DORA : relance complète de la chaîne, en une commande.
#
#   1. chargement de raw + reference dans HDFS (seulement si raw est absent)
#   2. pipeline Spark (processed + audit)
#   3. tables Hive + requêtes
#   4. tables HBase + chargement + démonstration
#
# Usage :
#   ./scripts/run_all.sh <dossier_datalake_local> [racine_hdfs] [namespace_hbase]
#
# Exemples :
#   Docker  : ./scripts/run_all.sh ~/tp08_datalake
#   Cluster : ID=$(whoami | tr '.-' '__')
#             HIVE_DB=dora_$ID SPARK_OPTS='--num-executors 2 --executor-cores 1 --executor-memory 512m' \
#             ./scripts/run_all.sh ~/tp08_datalake /user/$USER/datalake dora_$ID
#   (conteneur YARN limité à 1 Go sur le cluster : 512 Mo + 384 Mo de marge Spark = 896 Mo)
#
# Variables facultatives :
#   SPARK_OPTS        options supplémentaires de spark-submit (ressources sur le cluster)
#   HIVE_URL          adresse HiveServer2 (défaut : localhost, auth=noSasl)
#   HIVE_DB           base Hive (défaut : dora_projet ; cluster : dora_<identifiant>)
#   SANS_REQUETES=1   ne pas relancer les requêtes Hive (les plus longues), seulement les tables
# =============================================================================
set -euo pipefail

# Sur la gateway du cluster, les commandes Hadoop sont chargées par ces fichiers
for f in /etc/profile.d/hadoop.sh /etc/profile.d/spark.sh /etc/profile.d/hive.sh /etc/profile.d/hbase.sh; do
    if [ -f "$f" ]; then set +u; source "$f"; set -u; fi
done

PROJET="$(cd "$(dirname "$0")/.." && pwd)"
SOURCE="${1:?Usage : $0 <dossier_datalake_local> [racine_hdfs] [namespace_hbase]}"
BASE="${2:-/user/$(whoami)/datalake}"
NS="${3:-dora}"
read -r -a OPTS_SPARK <<< "${SPARK_OPTS:-}"

mkdir -p "$PROJET/logs"
JOURNAL="$PROJET/logs/run_all_$(date -u +%Y%m%dT%H%M%SZ).txt"
exec > >(tee "$JOURNAL") 2>&1          # tout ce qui suit est aussi écrit dans le journal

DEBUT=$(date +%s)
etape() { echo; echo "######## [$(date +%H:%M:%S)] $*"; }
duree() { echo "   -> terminé en $(( $(date +%s) - $1 )) s"; }

# --------------------------------------------------------------- 0. prérequis
etape "0/4 Vérification des prérequis"
for cmd in hdfs spark-submit beeline hbase python3; do
    command -v "$cmd" > /dev/null || { echo "ERREUR : commande '$cmd' introuvable"; exit 1; }
done
hdfs dfs -test -d / || { echo "ERREUR : HDFS ne répond pas"; exit 1; }
echo "   commandes présentes, HDFS accessible"
export HIVE_DB="${HIVE_DB:-dora_projet}"
echo "   source locale : $SOURCE | racine HDFS : $BASE | base Hive : $HIVE_DB | namespace HBase : $NS"
echo "   options Spark : ${SPARK_OPTS:-(aucune)}"

# --------------------------------------------------------------- 1. chargement
etape "1/4 Chargement de raw et reference dans HDFS"
T=$(date +%s)
if hdfs dfs -test -d "$BASE/raw"; then
    echo "   $BASE/raw existe déjà : chargement ignoré (raw n'est jamais écrasé)"
else
    "$PROJET/scripts/00_charger_datalake.sh" "$SOURCE" "$BASE"
fi
duree "$T"

# --------------------------------------------------------------- 2. Spark
etape "2/4 Pipeline Spark"
T=$(date +%s)
"$PROJET/scripts/10_lancer_pipeline.sh" "$BASE" "" "${OPTS_SPARK[@]}"
duree "$T"

# --------------------------------------------------------------- 3. Hive
etape "3/4 Hive"
T=$(date +%s)
if [ "${SANS_REQUETES:-0}" = "1" ]; then
    "$PROJET/scripts/20_hive.sh" "$BASE" tables
else
    "$PROJET/scripts/20_hive.sh" "$BASE" tout
fi
duree "$T"

# --------------------------------------------------------------- 4. HBase
etape "4/4 HBase"
T=$(date +%s)
"$PROJET/scripts/30_hbase.sh" "$BASE" "$NS"
duree "$T"

# --------------------------------------------------------------- bilan
etape "Bilan"
echo "   Durée totale : $(( $(date +%s) - DEBUT )) s"
echo "   Dernière exécution Spark : $(hdfs dfs -ls "$BASE/audit/run_summary" | awk -F'run_id=' 'NF>1{print $2}' | sort | tail -1)"
echo "   Contenu de processed (dossiers, fichiers, taille, chemin) :"
hdfs dfs -count -h "$BASE"/processed/* | sed 's/^/     /'
echo "   Journal complet : $JOURNAL"
hdfs dfs -mkdir -p "$BASE/audit/logs"
hdfs dfs -put -f "$JOURNAL" "$BASE/audit/logs/"
echo "   Journal archivé dans $BASE/audit/logs/"
