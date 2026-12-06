#!/bin/bash
# Lance la couche bronze pour une livraison, sur YARN (en local : PIPELINE_ENV=local).
# Usage (depuis l'hôte, dossier du projet) :
#   docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_bronze.sh J1
set -e
JOUR="${1:?Usage : lancer_bronze.sh J1|J2|J3}"
bash "$(dirname "$0")/lancer_job.sh" src/bronze/ingestion.py --jour "$JOUR"
