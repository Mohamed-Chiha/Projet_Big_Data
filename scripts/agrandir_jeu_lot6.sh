#!/bin/bash
# Jeu de mesure pour le lot 6 : les commandes de l'échantillon copiées N fois (40 par défaut,
# soit environ 4 millions de lignes, le volume d'une vraie livraison), puis passées en bronze.
# Tout est rangé sous /tmp/bench : le vrai /raw et le vrai /bronze ne sont pas touchés.
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/agrandir_jeu_lot6.sh [N]
set -e
N="${1:-40}"
B=/tmp/bench
hdfs dfs -rm -r -f -skipTrash $B >/dev/null
hdfs dfs -mkdir -p $B/raw/J1/commandes
for i in $(seq -w 1 "$N"); do
  for f in $(hdfs dfs -ls /raw/J1/commandes | awk '{print $NF}' | grep '\.csv$'); do
    hdfs dfs -cp "$f" "$B/raw/J1/commandes/$(basename "$f" .csv)_copie$i.csv" &
  done
  wait
done
hdfs dfs -du -s -h $B/raw/J1/commandes
spark-submit /workspace/src/bronze/ingestion.py --jour J1 \
  --source hdfs://namenode:8020$B/raw --cible hdfs://namenode:8020$B/bronze 2>/dev/null | grep commandes
