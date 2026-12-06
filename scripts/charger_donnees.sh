#!/bin/bash
# Envoie une livraison (J1, J2 ou J3) dans HDFS, dans /raw/<jour>/.
# À la main : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/charger_donnees.sh J1
# Les capteurs ne sont pas chargés ici : ils passent par tools/stream_replay.py.
set -e

JOUR="$1"
if [ -z "$JOUR" ]; then
  echo "Usage : charger_donnees.sh J1|J2|J3"
  exit 1
fi

# DATA_ROOT : dossier des livraisons vu depuis le conteneur client ; par défaut data/raw du projet,
# monté dans /workspace (un dossier hors du projet n'est pas visible dans le conteneur)
SOURCE="${DATA_ROOT:-/workspace/data/raw}/$JOUR"
if [ ! -d "$SOURCE" ]; then
  echo "Dossier introuvable : $SOURCE"
  echo "Copiez les données dans data/raw/$JOUR/ (voir data/README.md)."
  exit 1
fi

hdfs dfs -mkdir -p "/raw/$JOUR"
for d in commandes produits clients logs_web; do
  if [ -d "$SOURCE/$d" ]; then
    hdfs dfs -put -f "$SOURCE/$d" "/raw/$JOUR/"
    echo "OK : $d"
  else
    echo "Absent, ignoré : $d"
  fi
done

hdfs dfs -ls "/raw/$JOUR"
