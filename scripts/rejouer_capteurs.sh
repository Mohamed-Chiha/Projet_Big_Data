#!/bin/bash
# Dépose les fichiers capteurs d'une livraison dans /landing/capteurs, un toutes les 5 s.
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/rejouer_capteurs.sh J1 [options de stream_replay.py]
#   ex. --speed 10 (x10), --start-at 60 (reprise au 61e fichier), --limit 60
set -e
JOUR="${1:?Usage : rejouer_capteurs.sh J1|J2|J3 [options]}"
shift
SOURCE="${DATA_ROOT:-/workspace/data/raw}/$JOUR/capteurs"
python3 /workspace/tools/stream_replay.py --src "$SOURCE" --hdfs-dest /landing/capteurs "$@"
