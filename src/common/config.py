import os
import yaml

CHEMIN_DEFAUT = "/workspace/conf/pipeline.yaml"


def charger_config(chemin_fichier=None):
    chemin_fichier = chemin_fichier or os.environ.get("PIPELINE_CONF", CHEMIN_DEFAUT)
    with open(chemin_fichier, encoding="utf-8") as f:
        return yaml.safe_load(f)


def chemin(conf, zone, table=""):
    """chemin(conf, "silver", "produits") -> hdfs://namenode:8020/silver/produits"""
    base = f"{conf['hdfs']}{conf['chemins'][zone]}"
    return f"{base}/{table}" if table else base