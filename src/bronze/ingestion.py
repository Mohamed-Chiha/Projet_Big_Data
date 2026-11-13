"""Ingestion bronze : copie les fichiers bruts d'un jour en Parquet partitionné.

Usage (sur le cluster) :
    docker exec -e HADOOP_USER_NAME=etl client \
        spark-submit /workspace/src/bronze/ingestion.py --jour J1

Rejouer le même jour remplace sa partition : aucun doublon n'est créé.
"""
import argparse

from pyspark.sql import SparkSession, functions as F

# Une entrée par fichier reçu : nom de la table bronze -> (fichier, format)
SOURCES = {
    "transactions": ("transactions.csv", "csv"),
    "products": ("products.csv", "csv"),
    "customers": ("customers.csv", "csv"),
    "events": ("events.jsonl", "json"),
}


def lire_brut(spark, chemin, fmt):
    """Lit un fichier sans rien transformer (tout en texte pour les CSV)."""
    if fmt == "csv":
        return spark.read.option("header", True).csv(chemin)
    return spark.read.json(chemin)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jour", required=True, help="ex. J1")
    parser.add_argument("--source", default="hdfs://namenode:8020/raw")
    parser.add_argument("--cible", default="hdfs://namenode:8020/bronze")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"ingestion_bronze_{args.jour}").getOrCreate()
    # Seule la partition du jour traité est remplacée, les autres jours sont conservés
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    for table, (fichier, fmt) in SOURCES.items():
        chemin = f"{args.source}/{args.jour}/{fichier}"
        df = (lire_brut(spark, chemin, fmt)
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
