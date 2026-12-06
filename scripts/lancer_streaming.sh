#!/bin/bash
# Lance le streaming capteurs sur YARN.
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_streaming.sh [options]
#   --une-fois            traite les fichiers déjà déposés puis s'arrête
#   --duree 300           s'arrête après 300 s
#   --fichiers-par-lot 6  limite chaque micro-lot (6 fichiers = 30 s de flux)
# Le flux est alimenté en parallèle par rejouer_capteurs.sh.
set -e
cd /workspace
rm -f /tmp/src.zip
python3 -m zipfile -c /tmp/src.zip src
spark-submit --py-files /tmp/src.zip src/streaming/run_streaming.py "$@"
