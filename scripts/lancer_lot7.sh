#!/bin/bash
# Lot 7 : benchmark de performance, sur YARN. Même indicateur, version naïve contre leviers d'optimisation.
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot7.sh [etape] [options]
#   etape  : preparer | mesurer | rapport | tout (par défaut)
#   preparer  génère le jeu (20 M de commandes, performance.lignes) et l'écrit sous 9 formes dans /tmp/bench7 (le vrai /raw, /bronze... n'est pas touché)
#   mesurer   exécute les 39 scénarios (3 fois chacun), écrit docs/lot7/resultats.json et les plans explain
#   rapport   écrit docs/lot7/benchmark.md à partir de resultats.json
# Options (voir run_performance.py) : --lignes N, --repetitions N, --seulement a,b, --source silver --facteur 40,
#   --racine /tmp/autre, --resultats /tmp/dossier
# Variable LOT7_SPARK_OPTS : options ajoutées à spark-submit, ex. LOT7_SPARK_OPTS="--conf spark.executor.instances=3"
#   (essai du skew avec 3 cœurs : docker exec -e LOT7_SPARK_OPTS=... client bash .../lancer_lot7.sh mesurer --resultats docs/lot7/3_coeurs ...)
# Durée de « tout » avec les réglages du dépôt : environ 45 minutes.
set -e
cd /workspace
ETAPE="${1:-tout}"
[ $# -gt 0 ] && shift
rm -f /tmp/src.zip
python3 -m zipfile -c /tmp/src.zip src

lancer() {
  local etape="$1"; shift
  echo "=== lot 7 : $etape ==="
  spark-submit ${LOT7_SPARK_OPTS:-} --py-files /tmp/src.zip src/performance/run_performance.py "$etape" "$@" 2>"/tmp/lot7_$etape.log" \
    || { echo "ÉCHEC, fin du journal Spark :"; tail -30 "/tmp/lot7_$etape.log"; exit 1; }
}

case "$ETAPE" in
  preparer|mesurer) lancer "$ETAPE" "$@" ;;
  rapport) python3 -m src.performance.rapport "$@" ;;
  tout) lancer preparer "$@"; lancer mesurer "$@"; python3 -m src.performance.rapport "$@" ;;
  *) echo "étape inconnue : $ETAPE (preparer | mesurer | rapport | tout)"; exit 1 ;;
esac
