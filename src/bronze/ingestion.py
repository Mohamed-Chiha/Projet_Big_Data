"""Ingestion bronze : copie une livraison (J1, J2 ou J3) en Parquet partitionné par jour.

Usage (sur le cluster) :
    docker exec -e HADOOP_USER_NAME=etl client \
        spark-submit /workspace/src/bronze/ingestion.py --jour J1

Le bronze garde les données telles quelles : toutes les colonnes restent en texte.
Les schémas explicites et les contrôles qualité sont faits en silver.
Rejouer un même jour remplace sa partition : aucun doublon n'est créé.
Les capteurs ne passent pas ici : stream_replay.py les dépose pour le streaming.
"""
import argparse

from pyspark.sql import SparkSession, functions as F

# Une entrée par source : nom de la table bronze -> format du fichier brut
SOURCES = {
    "commandes": "csv",
    "produits": "csv",
    "clients": "csv",
    "logs_web": "text",
}


def lire_brut(spark, chemin, fmt):
    """Lit un dossier sans rien transformer."""
    if fmt == "csv":
        return (spark.read
                .option("header", True)
                .option("quote", '"')
                .option("escape", '"')
                .csv(chemin))
    # Logs Apache : une ligne brute par enregistrement, colonne « value »
    return spark.read.text(chemin)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jour", required=True, help="J1, J2 ou J3")
    parser.add_argument("--source", default="hdfs://namenode:8020/raw")
    parser.add_argument("--cible", default="hdfs://namenode:8020/bronze")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"ingestion_bronze_{args.jour}").getOrCreate()
    # Seule la partition du jour traité est remplacée, les autres jours sont conservés
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    for table, fmt in SOURCES.items():
        entree = f"{args.source}/{args.jour}/{table}"
        df = (lire_brut(spark, entree, fmt)
              .withColumn("ingest_date", F.lit(args.jour))
              .withColumn("source_file", F.input_file_name())
              .withColumn("ingest_ts", F.current_timestamp()))

        nb_brut = df.count()
        (df.write.mode("overwrite")
           .partitionBy("ingest_date")
           .parquet(f"{args.cible}/{table}"))

        # Contrôle : la partition écrite contient exactement les lignes lues
        nb_bronze = (spark.read.parquet(f"{args.cible}/{table}")
                     .filter(F.col("ingest_date") == args.jour).count())
        statut = "OK" if nb_brut == nb_bronze else "ÉCART"
        print(f"[{statut}] {table} : {nb_brut} lignes lues, {nb_bronze} en bronze")

    spark.stop()


if __name__ == "__main__":
    main()
