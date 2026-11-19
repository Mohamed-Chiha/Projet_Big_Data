#!/bin/bash
# Lance la couche silver sur YARN pour une livraison.
# Usage (depuis Ubuntu, dossier du projet) :
#   docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT="$(cat ~/.globaltech_sel)" \
#       client bash /workspace/scripts/lancer_silver.sh J1 [produits,clients,commandes,logs_web]
set -e
JOUR="${1:?Usage : lancer_silver.sh J1|J2|J3 [tables]}"
TABLES="${2:-produits,clients,commandes,logs_web}"

if [ -z "$PSEUDO_SALT" ]; then
  echo "PSEUDO_SALT absent : ajoutez -e PSEUDO_SALT=\"\$(cat ~/.globaltech_sel)\" à docker exec"
  exit 1
fi

# Les rejets clients contiennent des données personnelles en clair : lecture réservée à etl
hdfs dfs -mkdir -p /rejects/clients /rejects/clients_doublons
hdfs dfs -chmod 700 /rejects/clients /rejects/clients_doublons

cd /workspace
# Le code part vers YARN sous forme d'archive : /workspace n'existe que dans le conteneur client
rm -f /tmp/src.zip
python3 -m zipfile -c /tmp/src.zip src
spark-submit --py-files /tmp/src.zip src/silver/run_silver.py --jour "$JOUR" --tables "$TABLES"