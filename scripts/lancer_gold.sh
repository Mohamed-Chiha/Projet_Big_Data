#!/bin/bash
# Lance la couche gold sur YARN (recalcul complet à partir du silver ; en local : PIPELINE_ENV=local).
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_gold.sh
set -e
bash "$(dirname "$0")/lancer_job.sh" src/gold/run_gold.py
