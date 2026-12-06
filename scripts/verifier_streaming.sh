#!/bin/bash
# Vérifie les sorties du streaming capteurs (voir verifier_streaming.py).
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/verifier_streaming.sh
set -e
cd /workspace
rm -f /tmp/src.zip
python3 -m zipfile -c /tmp/src.zip src
spark-submit --py-files /tmp/src.zip scripts/verifier_streaming.py
