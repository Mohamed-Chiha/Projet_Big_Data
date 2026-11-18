"""Silver clients : nettoyage, dernière version de chaque client, pseudonymisation.

Recalcul complet depuis toutes les livraisons bronze jusqu'au jour traité.
Le sel de pseudonymisation vient de la variable d'environnement PSEUDO_SALT (jamais dans Git).
"""
import os

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.common import normalisation as N
from src.common.config import chemin
from src.common.qualite import (appliquer_regles, colonne_brut, compter, premier_par_cle,
                                separer, vers_doublons, vers_rejets)

EMAIL_OK = r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$"

COLONNES_SILVER = ["customer_id", "company_name", "email_hash", "email_domaine", "email_valide",
                   "country", "city", "segment", "created_at", "updated_at", "livraison"]


def normaliser(df):
    # trim et minuscules AVANT la déduplication : sinon les doublons à la casse près passent
    return df.select(
        colonne_brut(df),
        F.col("_corrupt_record"),
        N.texte("customer_id").alias("customer_id"),
        N.texte("company_name").alias("company_name"),
        F.lower(N.texte("email")).alias("email"),
        N.pays("country").alias("country"),
        N.texte("city").alias("city"),
        F.coalesce(N.texte("segment"), F.lit("Non renseigné")).alias("segment"),
        N.date("created_at").alias("created_at"),
        F.to_timestamp(F.trim(F.col("updated_at")), "yyyy-MM-dd'T'HH:mm:ss").alias("updated_at"),
        F.col("ingest_date"),
    )


def regles():
    return [
        ("ligne_malformee", F.col("_corrupt_record").isNotNull()),
        ("customer_id_invalide", F.col("customer_id").isNull() | ~F.col("customer_id").rlike(r"^C\d{7}$")),
    ]


def dedupliquer(valides):
    """Un client = une ligne : la mise à jour la plus récente gagne."""
    return premier_par_cle(valides, ["customer_id"],
                           [F.col("updated_at").desc_nulls_last(), F.col("ingest_date").desc()])


def pseudonymiser(df, sel):
    if not sel:
        raise ValueError("Sel de pseudonymisation absent : définir la variable PSEUDO_SALT")
    valide = F.coalesce(F.col("email").rlike(EMAIL_OK), F.lit(False))
    return (df
            .withColumn("email_valide", valide)
            .withColumn("email_hash", F.when(valide, F.sha2(F.concat(F.lit(sel), F.col("email")), 256)))
            .withColumn("email_domaine", F.when(valide, F.substring_index(F.col("email"), "@", -1)))
            .drop("email"))


def executer(spark, conf, jour):
    sel = os.environ.get("PSEUDO_SALT", "")
    bronze = (spark.read.option("mergeSchema", True).parquet(chemin(conf, "bronze", "clients"))
              .filter(F.col("ingest_date") <= jour))
    total = bronze.count()

    tag = appliquer_regles(normaliser(bronze), regles()).persist(StorageLevel.MEMORY_AND_DISK)
    valides, rejets = separer(tag)
    propres, doublons = dedupliquer(valides)

    (pseudonymiser(propres, sel).withColumnRenamed("ingest_date", "livraison")
        .select(*COLONNES_SILVER).coalesce(1)
        .write.mode("overwrite").parquet(chemin(conf, "silver", "clients")))
    # Les rejets gardent les valeurs brutes, donc des données personnelles en clair :
    # leurs dossiers sont en 700 (lecture réservée à etl), voir scripts/lancer_silver.sh
    vers_rejets(rejets).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "rejets", "clients"))
    vers_doublons(doublons).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "rejets", "clients_doublons"))
    tag.unpersist()

    jusqua = F.col("ingest_date") <= jour
    return {"total": total,
            "propres": compter(spark, chemin(conf, "silver", "clients")),
            "rejets": compter(spark, chemin(conf, "rejets", "clients"), jusqua),
            "doublons": compter(spark, chemin(conf, "rejets", "clients_doublons"), jusqua)}