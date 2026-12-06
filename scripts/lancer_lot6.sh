#!/bin/bash
# Lot 6 : même calcul (CA par pays + compteurs de lignes invalides) en Hadoop Streaming puis en Spark.
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot6.sh [J1] [/tmp/bench]
# Prérequis : /raw/<jour>/commandes chargé (charger_donnees.sh) et bronze fait (pour la variante bronze).
# 2e argument : jeu agrandi créé par agrandir_jeu_lot6.sh, lu à la place de /raw et /bronze.
set -e
JOUR="${1:-J1}"
RACINE="$2"
cd /workspace
SORTIE=$(python3 -c "import yaml; print(yaml.safe_load(open('config/pipeline.yaml'))['mapreduce']['sortie'])")
SORTIE="${RACINE:-$SORTIE}"
read DEBUT FIN < <(python3 -c "import yaml; p = yaml.safe_load(open('config/pipeline.yaml'))['livraisons']['$JOUR']; print(p['debut'], p['fin'])")
JAR=$(ls /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar)
ms() { date +%s%3N; }

hdfs dfs -mkdir -p "$SORTIE"
hdfs dfs -rm -r -f -skipTrash "$SORTIE/ca_pays_mapreduce" >/dev/null

echo "=== MapReduce (Hadoop Streaming) ==="
t0=$(ms)
hadoop jar "$JAR" \
  -D mapreduce.job.name="lot6_ca_pays_mapreduce_$JOUR" \
  -D mapreduce.job.reduces=1 \
  -files src/mapreduce/mapper.py,src/mapreduce/reducer.py \
  -mapper "python3 mapper.py $DEBUT $FIN" \
  -combiner "python3 reducer.py" \
  -reducer "python3 reducer.py" \
  -input "$RACINE/raw/$JOUR/commandes" \
  -output "$SORTIE/ca_pays_mapreduce" > /tmp/lot6_mapreduce.log 2>&1 || { tail -40 /tmp/lot6_mapreduce.log; exit 1; }
t_mr=$(( $(ms) - t0 ))
sed -n '/Counters:/,$p' /tmp/lot6_mapreduce.log \
  | grep -E "GlobalTech|lignes_|rejet_|commandes_|entetes|Map input records|Map output records|Combine output records|Reduce input records|HDFS: Number of bytes read|Launched map tasks|CPU time spent"
hdfs dfs -cat "$SORTIE/ca_pays_mapreduce/part-*"

rm -f /tmp/src.zip
python3 -m zipfile -c /tmp/src.zip src
echo "=== Spark, CSV brut ==="
t0=$(ms)
spark-submit --py-files /tmp/src.zip src/mapreduce/ca_pays_spark.py --jour "$JOUR" --entree raw --racine "$RACINE" 2>/dev/null
t_raw=$(( $(ms) - t0 ))
echo "=== Spark, Parquet bronze ==="
t0=$(ms)
spark-submit --py-files /tmp/src.zip src/mapreduce/ca_pays_spark.py --jour "$JOUR" --entree bronze --racine "$RACINE" 2>/dev/null
t_bronze=$(( $(ms) - t0 ))

echo
echo "Durée totale (soumission comprise)"
for ligne in "MapReduce:$t_mr" "Spark (CSV brut):$t_raw" "Spark (Parquet bronze):$t_bronze"; do
  awk -v n="${ligne%%:*}" -v t="${ligne##*:}" 'BEGIN { printf "  %-24s %7.1f s\n", n, t / 1000 }'
done
