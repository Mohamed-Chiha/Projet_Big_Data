"""Ingestion bronze : copie une livraison (J1, J2 ou J3) en Parquet partitionné par livraison.

Usage (sur le cluster ; en local : PIPELINE_ENV=local devant, voir config/local.yaml) :
    docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_bronze.sh J1

Le bronze garde les données telles quelles : toutes les colonnes restent en texte.
Aucune ligne n'est perdue :
  - le schéma (tout en texte) est construit à partir de l'en-tête du fichier, donc une
    colonne ajoutée dans une nouvelle livraison arrive en bronze sans modifier le code ;
  - une ligne au mauvais nombre de champs (séparateur « ; », ligne coupée, champs en trop)
    est conservée et copiée en entier dans la colonne _corrupt_record ;
  - un contrôle compare le nombre de lignes des fichiers bruts et celui du bronze.
Les contrôles qualité et les rejets sont faits en silver.
Rejouer un même jour remplace sa partition : aucun doublon n'est créé.
Les capteurs ne passent pas ici : stream_replay.py les dépose pour le streaming.
Chaque table est une étape de la table d'audit : lignes lues (fichiers bruts) et écrites (bronze).
"""
import argparse
import logging

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.utils import AnalysisException

from src.common.config import chemin
from src.common.execution import ajouter_option_env, lancer_job

JOURNAL = logging.getLogger("pipeline.bronze")

# Une entrée par source : nom de la table bronze -> format du fichier brut
SOURCES = {
    "commandes": "csv",
    "produits": "csv",
    "clients": "csv",
    "logs_web": "text",
}

COLONNE_CORROMPUE = "_corrupt_record"
COLONNES_TECHNIQUES = {"ingest_date", "source_file", "ingest_ts", COLONNE_CORROMPUE}
BOM = "﻿"


def lire_entete(spark, chemin):
    """Renvoie les colonnes de l'en-tête du premier fichier du dossier."""
    premiere = spark.read.text(chemin).first()
    if premiere is None:
        raise ValueError(f"Aucune donnée dans {chemin}")
    return [c.strip() for c in premiere[0].lstrip(BOM).split(",")]


def schema_texte(colonnes):
    """Schéma explicite : toutes les colonnes en texte, plus la colonne des lignes corrompues."""
    return StructType([StructField(c, StringType()) for c in colonnes]
                      + [StructField(COLONNE_CORROMPUE, StringType())])


def lire_brut(spark, chemin, fmt):
    """Lit un dossier sans rien transformer ni rien perdre."""
    if fmt == "csv":
        colonnes = lire_entete(spark, chemin)
        return (spark.read
                .option("header", True)
                .option("quote", '"')
                .option("escape", '"')
                .option("mode", "PERMISSIVE")
                .option("columnNameOfCorruptRecord", COLONNE_CORROMPUE)
                .schema(schema_texte(colonnes))
                .csv(chemin))
    # Logs Apache : une ligne brute par enregistrement, colonne « value »
    return spark.read.text(chemin)


def controler_brut(spark, chemin, fmt):
    """Compte les lignes des fichiers bruts, en un seul passage.

    Renvoie le nombre de lignes que le bronze doit contenir :
      - texte : toutes les lignes, y compris les lignes vides ;
      - CSV : toutes les lignes, moins l'en-tête de chaque fichier et les lignes vides
        (Spark les ignore ; elles ne portent aucune donnée).
    Pour un CSV, vérifie aussi que toutes les parts ont le même en-tête.
    """
    lignes = (spark.read.text(chemin)
              .select(F.regexp_replace("value", f"^{BOM}", "").alias("v"),
                      F.input_file_name().alias("fichier")))
    if fmt != "csv":
        return {"attendues": lignes.count(), "vides": None}

    colonnes = lire_entete(spark, chemin)
    est_entete = F.col("v").startswith(colonnes[0] + ",")
    stats = lignes.agg(
        F.count("*").alias("total"),
        F.countDistinct("fichier").alias("fichiers"),
        F.sum((F.trim("v") == "").cast("int")).alias("vides"),
        F.collect_set(F.when(est_entete, F.col("v"))).alias("entetes"),
    ).first()
    if len(stats["entetes"]) > 1:
        raise ValueError(f"En-têtes différents entre les fichiers de {chemin} : {stats['entetes']}")
    vides = stats["vides"] or 0
    return {"attendues": stats["total"] - stats["fichiers"] - vides, "vides": vides}


def comparer_schema(spark, chemin_table, colonnes):
    """Signale les colonnes apparues ou disparues par rapport aux livraisons déjà en bronze.
    Ne lit que les pieds de fichiers Parquet (métadonnées) : c'est rapide."""
    try:
        anciennes = spark.read.option("mergeSchema", True).parquet(chemin_table).columns
    except AnalysisException:
        return  # première livraison : rien à comparer
    anciennes = set(anciennes) - COLONNES_TECHNIQUES
    nouvelles = set(colonnes) - COLONNES_TECHNIQUES
    if nouvelles - anciennes:
        JOURNAL.warning("schéma de %s : nouvelles colonnes %s", chemin_table, sorted(nouvelles - anciennes))
    if anciennes - nouvelles:
        JOURNAL.warning("schéma de %s : colonnes absentes %s", chemin_table, sorted(anciennes - nouvelles))


def ingerer_table(spark, fmt, entree, sortie, jour, etape):
    """Copie un dossier brut dans sa table bronze, puis compare les lignes écrites aux lignes brutes."""
    attendu = controler_brut(spark, entree, fmt)
    df = (lire_brut(spark, entree, fmt)
          .withColumn("ingest_date", F.lit(jour))
          .withColumn("source_file", F.input_file_name())
          .withColumn("ingest_ts", F.current_timestamp()))
    comparer_schema(spark, sortie, df.columns)

    # Seule la partition du jour traité est remplacée (partitionOverwriteMode dynamic,
    # src/common/spark.py) : les autres jours sont conservés
    (df.write.mode("overwrite")
       .partitionBy("ingest_date")
       .parquet(sortie))

    # Contrôle sur ce qui est réellement écrit : aucune ligne perdue ni ajoutée
    bronze = spark.read.parquet(sortie).filter(F.col("ingest_date") == jour)
    nb_bronze = bronze.count()
    etape.compter(lues=attendu["attendues"], ecrites=nb_bronze)
    if fmt == "csv":
        nb_corrompues = bronze.filter(F.col(COLONNE_CORROMPUE).isNotNull()).count()
        etape.message = f"dont {nb_corrompues} mal formées ; {attendu['vides']} lignes vides ignorées"
    if nb_bronze != attendu["attendues"]:
        etape.ecart(f"{attendu['attendues']} lignes attendues, {nb_bronze} en bronze")


def lancer(spark, conf, jour, suivi, source=None, cible=None):
    """Une étape d'audit par table ; une table en erreur n'empêche pas les suivantes."""
    source = source or chemin(conf, "raw")
    cible = cible or chemin(conf, "bronze")
    for table, fmt in SOURCES.items():
        with suivi.etape(table, bloquante=False) as etape:
            ingerer_table(spark, fmt, f"{source}/{jour}/{table}", f"{cible}/{table}", jour, etape)


def main():
    parser = ajouter_option_env(argparse.ArgumentParser())
    parser.add_argument("--jour", required=True, help="J1, J2 ou J3")
    parser.add_argument("--source", default=None, help="remplace la zone raw de la configuration")
    parser.add_argument("--cible", default=None, help="remplace la zone bronze de la configuration")
    args = parser.parse_args()
    lancer_job("bronze", args.jour,
               lambda spark, conf, suivi: lancer(spark, conf, args.jour, suivi, args.source, args.cible),
               env=args.env, appli=f"ingestion_bronze_{args.jour}")


if __name__ == "__main__":
    main()
