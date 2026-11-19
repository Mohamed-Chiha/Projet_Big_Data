"""Silver produits : nettoyage, déduplication et historique SCD type 2.

Recalcul complet depuis toutes les livraisons bronze jusqu'au jour traité (J1, puis J1+J2,
puis J1+J2+J3). Toujours relancer la dernière livraison reçue : relancer J1 après J2
remettrait la table dans son état de J1.
"""
from pyspark import StorageLevel
from pyspark.sql import Window, functions as F

from src.common import normalisation as N
from src.common.config import chemin
from src.common.qualite import (appliquer_regles, colonne_brut, compter, premier_par_cle,
                                separer, vers_doublons, vers_rejets)

FAMILLES = {
    "domotique": "Domotique",
    "distribution électrique": "Distribution électrique",
    "éclairage": "Éclairage",
    "automatisme": "Automatisme",
    "câblage": "Câblage",
    "sécurité": "Sécurité",
}

COLONNES_SILVER = ["product_sk", "product_id", "product_name", "family", "category",
                   "unit_price_eur", "valid_from", "valid_to", "is_current", "version",
                   "extracted_at", "livraison"]


def normaliser(df):
    return df.select(
        colonne_brut(df),
        F.col("_corrupt_record"),
        N.texte("product_id").alias("product_id"),
        N.texte("product_name").alias("product_name"),
        # « DOMOTIQUE », « domotique », «  Domotique » -> « Domotique »
        F.coalesce(N.carte(FAMILLES)[F.lower(F.trim(F.col("family")))],
                   N.texte("family")).alias("family"),
        N.texte("category").alias("category"),
        N.montant("unit_price_eur").alias("unit_price_eur"),
        N.date("updated_at").alias("valid_from"),
        F.to_timestamp(F.trim(F.col("extracted_at")), "yyyy-MM-dd'T'HH:mm:ss").alias("extracted_at"),
        F.col("ingest_date"),
    )


def regles():
    return [
        ("ligne_malformee", F.col("_corrupt_record").isNotNull()),
        ("product_id_invalide", F.col("product_id").isNull() | ~F.col("product_id").rlike(r"^P\d{5}$")),
        ("prix_invalide", F.col("unit_price_eur").isNull() | (F.col("unit_price_eur") <= 0)),
        ("date_version_invalide", F.col("valid_from").isNull()),
    ]


def dedupliquer(valides):
    """Même produit et même date de version : l'extraction la plus récente gagne."""
    return premier_par_cle(valides, ["product_id", "valid_from"],
                           [F.col("extracted_at").desc_nulls_last(), F.col("ingest_date").desc()])


def construire_scd2(versions):
    w = Window.partitionBy("product_id").orderBy("valid_from")
    return (versions
            .withColumn("valid_to", F.lead("valid_from").over(w))       # borne exclue
            .withColumn("is_current", F.col("valid_to").isNull())
            .withColumn("version", F.row_number().over(w))
            .withColumn("product_sk", F.xxhash64("product_id", "valid_from"))
            .withColumnRenamed("ingest_date", "livraison")
            .select(*COLONNES_SILVER))


def executer(spark, conf, jour):
    bronze = (spark.read.option("mergeSchema", True).parquet(chemin(conf, "bronze", "produits"))
              .filter(F.col("ingest_date") <= jour))                    # "J1" < "J2" < "J3"
    total = bronze.count()

    tag = appliquer_regles(normaliser(bronze), regles()).persist(StorageLevel.MEMORY_AND_DISK)
    valides, rejets = separer(tag)
    versions, doublons = dedupliquer(valides)

    # Table minuscule : un seul fichier suffit
    construire_scd2(versions).coalesce(1).write.mode("overwrite") \
        .parquet(chemin(conf, "silver", "produits"))
    vers_rejets(rejets).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "rejets", "produits"))
    vers_doublons(doublons).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "rejets", "produits_doublons"))
    tag.unpersist()

    jusqua = F.col("ingest_date") <= jour
    return {"total": total,
            "propres": compter(spark, chemin(conf, "silver", "produits")),
            "rejets": compter(spark, chemin(conf, "rejets", "produits"), jusqua),
            "doublons": compter(spark, chemin(conf, "rejets", "produits_doublons"), jusqua)}