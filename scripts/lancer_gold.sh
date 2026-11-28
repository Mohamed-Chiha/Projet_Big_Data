#!/bin/bash
# Lance la couche gold sur YARN (recalcul complet à partir du silver).
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_gold.sh
set -e
cd /workspace
rm -f /tmp/src.zip
python3 -m zipfile -c /tmp/src.zip src
spark-submit --py-files /tmp/src.zip src/gold/run_gold.py