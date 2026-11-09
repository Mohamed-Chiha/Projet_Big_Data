#!/bin/bash
set -e

case "$1" in
  namenode)
    # Formater seulement si c'est le premier démarrage
    if [ ! -f /hadoop/dfs/name/current/VERSION ]; then
      hdfs namenode -format -force -nonInteractive -clusterId globaltech-cluster
    fi
    exec hdfs namenode
    ;;
  datanode)
    exec hdfs datanode
    ;;
  resourcemanager)
    exec yarn resourcemanager
    ;;
  nodemanager)
    exec yarn nodemanager
    ;;
  historyserver)
    # Attendre que HDFS soit prêt, puis créer le dossier des logs Spark
    until hdfs dfs -mkdir -p /spark-logs 2>/dev/null; do
      echo "En attente de HDFS..."; sleep 5
    done
    hdfs dfs -chmod 1777 /spark-logs
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.history.HistoryServer
    ;;
  client)
    # Le conteneur reste allumé : on s'y connecte pour travailler
    exec sleep infinity
    ;;
  *)
    exec "$@"
    ;;
esac
