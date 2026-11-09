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
  *)
    exec "$@"
    ;;
esac
