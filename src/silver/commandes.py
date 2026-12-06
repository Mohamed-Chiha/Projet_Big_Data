"""Silver commandes : normalisation, contrôles qualité en un passage, rejets, déduplication.

Une livraison est traitée à la fois ; sa partition ingest_date est remplacée
(rejeu sans doublon). Les référentiels silver produits et clients doivent exister.
"""
import logging

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.common import normalisation as N
from src.common.config import chemin
from src.common.qualite import (appliquer_regles, colonne_brut, compter, premier_par_cle,
                                separer, vers_doublons, vers_rejets)

STATUTS = ["COMPLETED", "SHIPPED", "CANCELLED", "RETURNED"]
CANAUX = ["web", "edi", "commercial", "partenaire"]
# Ordre du cycle de vie : en cas de conflit, le statut le plus avancé gagne (hypothèse)
RANG_STATUT = {"RETURNED": 4, "CANCELLED": 3, "COMPLETED": 2, "SHIPPED": 1}
QUANTITE_ATYPIQUE = 200
JOURNAL = logging.getLogger("pipeline.silver")

COLONNES_CONNUES = ["order_id", "order_ts", "customer_id", "product_id", "quantity",
                    "unit_price_eur", "country", "warehouse_id", "channel", "status"]
COLONNES_TECHNIQUES = ["_corrupt_record", "ingest_date", "source_file", "ingest_ts"]

COLONNES_SILVER = ["order_id", "order_ts", "order_date", "customer_id", "product_id", "quantity",
                   "unit_price_eur", "montant_ligne", "country", "warehouse_id", "channel",
                   "status", "fk_produit_ok", "fk_client_ok", "flag_quantite_atypique",
                   "ingest_date"]


def colonnes_inconnues(df):
    """Changement de schéma : colonnes arrivées en bronze que le silver ne traite pas encore."""
    return sorted(set(df.columns) - set(COLONNES_CONNUES) - set(COLONNES_TECHNIQUES))


def normaliser(df):
    quantite = F.trim(F.col("quantity"))
    entrepot = N.texte("warehouse_id")
    # Pays manquant : on le déduit de l'entrepôt (WH-FR-01 -> FR)
    pays_entrepot = F.when(entrepot.rlike(r"^WH-[A-Z]{2}-\d{2}$"), F.substring(entrepot, 4, 2))
    return df.select(
        colonne_brut(df),
        F.col("_corrupt_record"),
        N.texte("order_id").alias("order_id"),
        N.horodatage("order_ts").alias("order_ts"),
        N.texte("customer_id").alias("customer_id"),
        N.texte("product_id").alias("product_id"),
        F.when(quantite.rlike(r"^\d+$"), quantite.cast("int")).alias("quantity"),
        N.montant("unit_price_eur").alias("unit_price_eur"),
        F.coalesce(N.pays("country"), pays_entrepot).alias("country"),
        entrepot.alias("warehouse_id"),
        F.lower(N.texte("channel")).alias("channel"),
        F.upper(N.texte("status")).alias("status"),
        F.col("ingest_date"),
        F.col("source_file"),
    )


def regles(debut, fin):
    debut, fin = F.lit(debut).cast("timestamp"), F.lit(fin).cast("timestamp")
    return [
        ("ligne_malformee", F.col("_corrupt_record").isNotNull()),
        ("order_id_manquant", F.col("order_id").isNull()),
        ("order_ts_invalide", F.col("order_ts").isNull()),
        ("order_ts_hors_periode", (F.col("order_ts") < debut) | (F.col("order_ts") >= fin)),
        ("client_manquant", F.col("customer_id").isNull()),
        ("product_id_invalide", F.col("product_id").isNull() | ~F.col("product_id").rlike(r"^P\d{5}$")),
        ("quantite_invalide", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
        ("prix_invalide", F.col("unit_price_eur").isNull() | (F.col("unit_price_eur") <= 0)),
        ("pays_inconnu", F.col("country").isNull()),
        ("statut_inconnu", F.col("status").isNull() | ~F.col("status").isin(STATUTS)),
        ("canal_inconnu", F.col("channel").isNull() | ~F.col("channel").isin(CANAUX)),
    ]


def dedupliquer(valides):
    rang = N.carte(RANG_STATUT)[F.col("status")]
    return premier_par_cle(valides, ["order_id"], [rang.desc(), F.col("source_file")])


def enrichir(propres, produits, clients):
    """Signale les orphelins sans les rejeter (un référentiel peut arriver dans un delta suivant).
    Référentiels petits -> broadcast : pas de shuffle sur la clé déséquilibrée P00042."""
    ids_p = produits.select("product_id").distinct().withColumn("fk_produit_ok", F.lit(True))
    ids_c = clients.select("customer_id").distinct().withColumn("fk_client_ok", F.lit(True))
    return (propres
            .join(F.broadcast(ids_p), "product_id", "left")
            .join(F.broadcast(ids_c), "customer_id", "left")
            .fillna(False, subset=["fk_produit_ok", "fk_client_ok"])
            .withColumn("flag_quantite_atypique", F.col("quantity") > QUANTITE_ATYPIQUE)
            .withColumn("order_date", F.to_date("order_ts"))
            .withColumn("montant_ligne", F.col("quantity") * F.col("unit_price_eur")))


def executer(spark, conf, jour):
    periode = conf["livraisons"][jour]
    bronze = (spark.read.option("mergeSchema", True).parquet(chemin(conf, "bronze", "commandes"))
              .filter(F.col("ingest_date") == jour))
    inconnues = colonnes_inconnues(bronze)
    if inconnues:
        JOURNAL.warning("schéma des commandes %s : colonnes non traitées par le silver %s", jour, inconnues)
    total = bronze.count()

    # « tag » sert deux fois (rejets et valides) : sans cache, le bronze serait relu deux fois
    tag = (appliquer_regles(normaliser(bronze), regles(periode["debut"], periode["fin"]))
           .persist(StorageLevel.MEMORY_AND_DISK))
    valides, rejets = separer(tag)
    propres, doublons = dedupliquer(valides)
    propres = enrichir(propres,
                       spark.read.parquet(chemin(conf, "silver", "produits")),
                       spark.read.parquet(chemin(conf, "silver", "clients")))

    propres.select(*COLONNES_SILVER).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "silver", "commandes"))
    vers_rejets(rejets).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "rejets", "commandes"))
    vers_doublons(doublons).write.mode("overwrite").partitionBy("ingest_date") \
        .parquet(chemin(conf, "rejets", "commandes_doublons"))
    tag.unpersist()

    du_jour = F.col("ingest_date") == jour
    return {"total": total,
            "propres": compter(spark, chemin(conf, "silver", "commandes"), du_jour),
            "rejets": compter(spark, chemin(conf, "rejets", "commandes"), du_jour),
            "doublons": compter(spark, chemin(conf, "rejets", "commandes_doublons"), du_jour)}