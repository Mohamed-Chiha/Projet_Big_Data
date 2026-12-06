#!/bin/bash
# Prépare HDFS : dossiers, droits et quotas. Sans risque si on le relance.
# À la main : docker exec client bash /workspace/scripts/init_hdfs.sh
set -e

echo "Attente du NameNode..."
until hdfs dfsadmin -safemode get >/dev/null 2>&1; do sleep 5; done
hdfs dfsadmin -safemode wait

DOSSIERS="/raw /bronze /silver /rejects /gold /checkpoints /landing /audit"

hdfs dfs -mkdir -p $DOSSIERS /user/etl /spark-logs
hdfs dfs -chown -R etl:hadoop $DOSSIERS /user/etl
# Non récursif : une relance ne doit pas rouvrir les rejets qui contiennent des données
# personnelles en clair (dossiers en 700, posés par lancer_silver.sh)
hdfs dfs -chmod 755 $DOSSIERS
hdfs dfs -chmod 1777 /spark-logs
# Zone de travail des jobs MapReduce (lot 6) : chaque utilisateur y crée son dossier
hdfs dfs -mkdir -p /tmp
hdfs dfs -chmod 1777 /tmp

# Les quotas comptent les 3 copies : 15g correspondent à environ 5 Go de données
hdfs dfsadmin -setSpaceQuota 15g /raw
hdfs dfsadmin -setSpaceQuota 15g /bronze
hdfs dfsadmin -setSpaceQuota 15g /silver
hdfs dfsadmin -setSpaceQuota 3g /rejects
hdfs dfsadmin -setSpaceQuota 5g /gold
# Checkpoints du streaming : moins de 1 Mo réel sur J1, mais HDFS réserve un bloc complet
# (128 Mo x 3 copies) pour chaque fichier en cours d'écriture, et l'état du streaming écrit
# plusieurs fichiers à la fois : avec 1g, le job dépassait le quota (1,13 Go réservés).
hdfs dfsadmin -setSpaceQuota 10g /checkpoints
hdfs dfsadmin -setSpaceQuota 2g /landing
# Table d'audit (lot 8) : quelques Ko par exécution
hdfs dfsadmin -setSpaceQuota 1g /audit

hdfs dfs -count -q -h -v $DOSSIERS
echo "HDFS prêt."
