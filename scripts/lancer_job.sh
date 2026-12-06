#!/bin/bash
# Lance un job Python du projet avec spark-submit, sur le cluster ou en local : seule la configuration change.
# Dans le conteneur client :
#   docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1
#   docker exec -e PIPELINE_ENV=local client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1
# Sur un poste ou dans la CI (pyspark installé par pip, Java 11) :
#   PIPELINE_ENV=local bash scripts/lancer_job.sh src/exemple.py --jour J1
# PIPELINE_ENV choisit config/<env>.yaml (cluster par défaut) : master Spark, stockage, dossier des journaux.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ $# -lt 1 ]; then echo "Usage : lancer_job.sh <script.py> [arguments du job]"; exit 1; fi

# Le code part vers les exécuteurs YARN sous forme d'archive : /workspace n'existe que dans le conteneur client.
# Une archive par lancement : deux jobs lancés en même temps ne s'écrasent pas.
TRAVAIL=$(mktemp -d)
trap 'rm -rf "$TRAVAIL"' EXIT
python3 -m zipfile -c "$TRAVAIL/src.zip" src
spark-submit --py-files "$TRAVAIL/src.zip" "$@"
