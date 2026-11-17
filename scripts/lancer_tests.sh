#!/bin/bash
# Lance les tests pytest dans le conteneur client (Spark en local, pas sur YARN).
# Usage : docker exec client bash /workspace/scripts/lancer_tests.sh [options pytest]
set -e
cd /workspace
# pyspark est livré avec Spark mais n'est pas dans le PYTHONPATH par défaut
PY4J=$(ls /opt/spark/python/lib/py4j-*-src.zip)
export PYTHONPATH="/opt/spark/python:${PY4J}:/workspace"
export PYSPARK_PYTHON=python3
python3 -m pytest -q "$@"
