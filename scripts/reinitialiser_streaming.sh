#!/bin/bash
# Repart de zéro : vide le dépôt, les checkpoints et les sorties du streaming capteurs.
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/reinitialiser_streaming.sh
hdfs dfs -rm -r -f -skipTrash /landing/capteurs /checkpoints/capteurs /silver/capteurs \
  /gold/capteurs_alertes /gold/capteurs_fenetres /rejects/capteurs
hdfs dfs -mkdir -p /landing/capteurs
