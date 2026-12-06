#!/bin/bash
# Preuve de la reprise après arrêt et de l'écriture idempotente du streaming capteurs.
# Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/prouver_reprise_streaming.sh [J1]
#
# 1. la première moitié des fichiers arrive, le flux la traite ;
# 2. panne simulée : le dernier commit de chaque checkpoint est effacé, comme si le job
#    était tombé après avoir écrit ses fichiers mais avant de valider le micro-lot ;
# 3. au redémarrage, Spark rejoue ce micro-lot (même batch_id) : la partition est remplacée ;
# 4. la seconde moitié arrive, le flux reprend là où il s'était arrêté ;
# 5. verifier_streaming.py compare tout au calcul batch : aucun doublon, rien de perdu.
set -e
JOUR="${1:-J1}"
S=/workspace/scripts
fichiers() { hdfs dfs -ls -R /silver/capteurs | grep -c '\.parquet$'; }

bash $S/reinitialiser_streaming.sh >/dev/null 2>&1
echo "== 1. Fichiers 1 à 60, premier lancement"
bash $S/rejouer_capteurs.sh "$JOUR" --limit 60 --speed 100 | tail -1
bash $S/lancer_streaming.sh --une-fois --fichiers-par-lot 6 2>/dev/null | grep -E "^\[" || true
avant=$(fichiers)

echo "== 2. Panne simulée : dernier commit effacé"
for q in rejets evenements fenetres; do
  d=/checkpoints/capteurs/$q
  n=$(hdfs dfs -ls $d/commits | awk '{print $NF}' | grep -oE '[0-9]+$' | sort -n | tail -1)
  # Un dernier micro-lot sans donnée (il ne sert qu'à avancer le watermark) ne prouve rien :
  # on l'efface entièrement et on vise le micro-lot précédent, qui a écrit des lignes.
  if [ "$(hdfs dfs -cat $d/offsets/$n | tail -1)" = "$(hdfs dfs -cat $d/offsets/$((n - 1)) | tail -1)" ]; then
    hdfs dfs -rm -skipTrash $d/offsets/$n $d/commits/$n >/dev/null
    n=$((n - 1))
  fi
  hdfs dfs -rm -skipTrash $d/commits/$n >/dev/null
  echo "   $q : micro-lot $n écrit mais non validé"
done

echo "== 3. Redémarrage sans nouveau fichier : le micro-lot non validé est rejoué"
bash $S/lancer_streaming.sh --une-fois 2>/dev/null | grep -E "^\[" || true
apres=$(fichiers)
echo "   fichiers Parquet du silver : $avant avant, $apres après le rejeu (remplacés, pas ajoutés)"

echo "== 4. Fichiers 61 à 120, le flux reprend"
bash $S/rejouer_capteurs.sh "$JOUR" --start-at 60 --speed 100 | tail -1
bash $S/lancer_streaming.sh --une-fois --fichiers-par-lot 6 2>/dev/null | grep -E "^\[" || true

echo "== 5. Vérification"
bash $S/verifier_streaming.sh 2>/dev/null
