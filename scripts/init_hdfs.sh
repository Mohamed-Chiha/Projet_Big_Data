#!/bin/bash
# Prépare HDFS : dossiers, droits et quotas. Sans risque si on le relance.
# Lancé automatiquement par le service hdfs-init de docker-compose.
# À la main : docker exec client bash /workspace/scripts/init_hdfs.sh
set -e

echo "Attente du NameNode..."
until hdfs dfsadmin -safemode get >/dev/null 2>&1; do sleep 5; done
hdfs dfsadmin -safemode wait

DOSSIERS="/raw /bronze /silver /rejects /gold /checkpoints"

hdfs dfs -mkdir -p $DOSSIERS /user/etl /spark-logs
hdfs dfs -chown -R etl:hadoop $DOSSIERS /user/etl
hdfs dfs -chmod -R 755 $DOSSIERS
hdfs dfs -chmod 1777 /spark-logs

# Les quotas comptent les 3 copies : 15g correspondent à environ 5 Go de données
hdfs dfsadmin -setSpaceQuota 15g /raw
hdfs dfsadmin -setSpaceQuota 15g /bronze
hdfs dfsadmin -setSpaceQuota 15g /silver
hdfs dfsadmin -setSpaceQuota 3g /rejects
hdfs dfsadmin -setSpaceQuota 5g /gold
hdfs dfsadmin -setSpaceQuota 1g /checkpoints

hdfs dfs -count -q -h -v $DOSSIERS
echo "HDFS prêt."
