"""Session Spark construite à partir de la configuration de l'environnement.

Le master vient de config/<env>.yaml : « yarn » sur le cluster, « local[*] » ailleurs. Un réglage
fait ici l'emporte sur spark-defaults.conf et sur les options de spark-submit : le même
spark-submit lance donc le job sur YARN ou en local selon PIPELINE_ENV.
"""
from pyspark.sql import SparkSession


def options_session(conf):
    """Réglages de chaque session : ceux du projet, puis ceux de l'environnement (spark.options)."""
    s = conf["spark"]
    return {
        "spark.sql.session.timeZone": conf.get("fuseau", "Europe/Paris"),
        "spark.sql.legacy.timeParserPolicy": "CORRECTED",
        # Écrire une partition (un jour) ne supprime pas les autres
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.sql.shuffle.partitions": str(s["shuffle_partitions"]),
        **{cle: str(valeur) for cle, valeur in (s.get("options") or {}).items()},
    }


def creer_session(nom, conf):
    builder = SparkSession.builder.appName(nom).master(conf["spark"]["master"])
    for cle, valeur in options_session(conf).items():
        builder = builder.config(cle, valeur)
    return builder.getOrCreate()
