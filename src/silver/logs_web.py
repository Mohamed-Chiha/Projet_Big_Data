"""Silver logs web : parsing du format Apache combined (+ temps de réponse en ms).

regexp_extract est natif (exécuté dans la JVM) : pas d'UDF.
Une adresse IP est une donnée personnelle : elle est remplacée par un pseudonyme.
"""
import os

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.common.config import chemin
from src.common.qualite import appliquer_regles, colonne_brut, compter, separer, vers_rejets

REGEX = (r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) (\S+)" (\d{3}) (\d+|-) '
         r'"([^"]*)" "([^"]*)" (\d+)$')
CHAMPS = ["ip", "ts_brut", "methode", "url", "protocole", "statut", "octets",
          "referer", "user_agent", "temps_reponse_ms"]

COLONNES_SILVER = ["ip_hash", "ts", "log_date", "methode", "url", "protocole", "statut",
                   "octets", "referer", "user_agent", "temps_reponse_ms", "ingest_date"]


def normaliser(df, sel):
    if not sel:
        raise ValueError("Sel de pseudonymisation absent : définir la variable PSEUDO_SALT")
    champs = [F.regexp_extract("value", REGEX, i + 1).alias(n) for i, n in enumerate(CHAMPS)]
    p = df.select(colonne_brut(df), F.col("value").rlike(REGEX).alias("_ok"), *champs,
                  F.col("ingest_date"))
    return (p.select(
                "brut", "_ok",
                F.sha2(F.concat(F.lit(sel), F.col("ip")), 256).alias("ip_hash"),
                 F.coalesce(F.to_timestamp("ts_brut", "dd/MMM/yyyy:HH:mm:ss Z"),
                           F.to_timestamp("ts_brut", "yyyy-MM-dd HH:mm:ss")).alias("ts"),
                "methode", "url", "protocole",
                F.col("statut").cast("int").alias("statut"),
                F.when(F.col("octets").rlike(r"^\d+$"), F.col("octets").cast("long")).alias("octets"),
                "referer", "user_agent",
                F.col("temps_reponse_ms").cast("int").alias("temps_reponse_ms"),
                "ingest_date")
            .withColumn("log_date", F.to_date("ts")))


def regles():
    return [
        ("ligne_log_malformee", ~F.col("_ok")),
        ("horodatage_invalide", F.col("_ok") & F.col("ts").isNull()),
    ]


def executer(spark, conf, jour):
    sel = os.environ.get("PSEUDO_SALT", "")
    bronze = spark.read.parquet(chemin(conf, "bronze", "logs_web")).filter(F.col("ingest_date") == jour)
    total = bronze.count()

    tag = appliquer_regles(normaliser(bronze, sel), regles()).persist(StorageLevel.MEMORY_AND_DISK)
    valides, rejets = separer(tag)
    # Pas de déduplication : deux requêtes identiques sont deux événements réels
    valides.select(*COLONNES_SILVER).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "silver", "logs_web"))
    vers_rejets(rejets).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "rejets", "logs_web"))
    tag.unpersist()

    du_jour = F.col("ingest_date") == jour
    return {"total": total,
            "propres": compter(spark, chemin(conf, "silver", "logs_web"), du_jour),
            "rejets": compter(spark, chemin(conf, "rejets", "logs_web"), du_jour),
            "doublons": 0}