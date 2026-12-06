#!/bin/bash
# Enchaîne bronze, silver et gold pour une livraison ; s'arrête au premier job en échec
# (un job finit en erreur dès qu'une de ses étapes est en écart ou en erreur, voir la table d'audit).
# Cluster : docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT="$(cat ~/.globaltech_sel)" \
#               client bash /workspace/scripts/lancer_pipeline.sh J1
# Local   : PIPELINE_ENV=local PSEUDO_SALT=... bash scripts/lancer_pipeline.sh J1   (livraison dans data/raw/J1)
set -e
JOUR="${1:?Usage : lancer_pipeline.sh J1|J2|J3}"
D="$(dirname "$0")"
bash "$D/lancer_bronze.sh" "$JOUR"
bash "$D/lancer_silver.sh" "$JOUR"
bash "$D/lancer_gold.sh"
