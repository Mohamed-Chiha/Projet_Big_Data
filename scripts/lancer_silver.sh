#!/bin/bash
# Lance la couche silver pour une livraison, sur YARN (en local : PIPELINE_ENV=local).
# Usage (depuis l'hôte, dossier du projet) :
#   docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT="$(cat ~/.globaltech_sel)" \
#       client bash /workspace/scripts/lancer_silver.sh J1 [produits,clients,commandes,logs_web]
set -e
JOUR="${1:?Usage : lancer_silver.sh J1|J2|J3 [tables]}"
TABLES="${2:-produits,clients,commandes,logs_web}"

if [ -z "${PSEUDO_SALT:-}" ]; then
  echo "PSEUDO_SALT absent : ajoutez -e PSEUDO_SALT=\"\$(cat ~/.globaltech_sel)\" à docker exec"
  exit 1
fi

# Les rejets clients (nom, e-mail, téléphone) et logs web (adresse IP) contiennent des données
# personnelles en clair : lecture réservée à etl.
# Chemin lu dans la configuration, pour suivre PIPELINE_STOCKAGE (ex. racine de démonstration).
if [ "${PIPELINE_ENV:-cluster}" = "cluster" ]; then
  REJETS=$(cd "$(dirname "$0")/.." && python3 -c 'from src.common.config import charger_config, chemin; print(chemin(charger_config(), "rejets"))')
  hdfs dfs -mkdir -p "$REJETS/clients" "$REJETS/clients_doublons" "$REJETS/logs_web"
  hdfs dfs -chmod 700 "$REJETS/clients" "$REJETS/clients_doublons" "$REJETS/logs_web"
fi

bash "$(dirname "$0")/lancer_job.sh" src/silver/run_silver.py --jour "$JOUR" --tables "$TABLES"
