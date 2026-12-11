#!/usr/bin/env bash
# Crée (ou recrée) les tables Hive puis exécute les requêtes demandées.
#
# Usage : ./scripts/20_hive.sh [racine_hdfs] [tables|requetes|tout]
#   HIVE_DB=dora_<identifiant> ./scripts/20_hive.sh …    # base Hive (cluster partagé : une par étudiant)
#   HIVE_URL=jdbc:hive2://... ./scripts/20_hive.sh      # autre serveur (cluster)
set -euo pipefail

PROJET="$(cd "$(dirname "$0")/.." && pwd)"
BASE="${1:-/user/$(whoami)/datalake}"
QUOI="${2:-tout}"
# Le HiveServer2 du cours (Docker et cluster) n'utilise pas d'authentification SASL
HIVE_DB="${HIVE_DB:-dora_projet}"
HIVE_URL="${HIVE_URL:-jdbc:hive2://localhost:10000/default;auth=noSasl}"

lancer() {
    echo ">>> $1 (base Hive : $HIVE_DB)"
    beeline -u "$HIVE_URL" -n "$(whoami)" --silent=true --showHeader=true \
            --outputformat=table --hivevar base="$BASE" --hivevar db="$HIVE_DB" -f "$PROJET/hive/$1"
}

# Test de connexion : on s'arrête tout de suite si HiveServer2 ne répond pas
if ! beeline -u "$HIVE_URL" -n "$(whoami)" --silent=true -e "SELECT 1;" > /dev/null 2>&1; then
    echo "ERREUR : connexion impossible à $HIVE_URL (HiveServer2 démarré ? port 10000 ?)"
    exit 1
fi

mkdir -p "$PROJET/logs"
SORTIE="$PROJET/logs/hive_$(date -u +%Y%m%dT%H%M%SZ).txt"
{
  case "$QUOI" in
    tables)   lancer 01_creer_tables.sql ;;
    requetes) lancer 02_requetes.sql ;;
    tout)     lancer 01_creer_tables.sql; lancer 02_requetes.sql ;;
    *) echo "Usage : $0 [racine_hdfs] [tables|requetes|tout]"; exit 1 ;;
  esac
} 2>&1 | tee "$SORTIE"
echo "Résultats enregistrés dans $SORTIE"
