"""Dispositions de stockage comparées au lot 7 : format, compression, partitionnement, taille des fichiers.

Chaque disposition est un dossier de `performance.racine` contenant les mêmes commandes.
"""
from pyspark.sql import functions as F

FORMAT_TS = "yyyy-MM-dd'T'HH:mm:ss"
SCHEMA_CSV = ("order_id string, order_ts timestamp, order_date date, customer_id string, product_id string, "
              "quantity int, unit_price_eur decimal(12,2), country string, channel string, status string, "
              "annee_mois string")

# Dispositions écrites par `preparer` : nom -> description
ECRITURES = {
    "csv": "CSV brut, en-tête, en parts comme une livraison",
    "parquet_snappy": "Parquet, compression snappy (défaut de Spark)",
    "parquet_none": "Parquet, sans compression",
    "parquet_gzip": "Parquet, compression gzip",
    "parquet_zstd": "Parquet, compression zstd",
    "orc_snappy": "ORC, compression snappy",
    "parquet_mois_naif": "Parquet partitionné par mois, écrit sans regrouper (beaucoup de petits fichiers)",
    "parquet_mois_compact": "Parquet partitionné par mois, un fichier par mois",
}

# Disposition lue -> dossier. Les deux lectures CSV partagent les mêmes fichiers.
DOSSIERS = {"csv_infer": "csv", "csv_schema": "csv", **{nom: nom for nom in ECRITURES if nom != "csv"}}


def nom_mois_compact(compression):
    """Disposition finale : partitionnée par mois, avec la compression retenue."""
    return "parquet_mois_compact" if compression == "snappy" else f"parquet_mois_compact_{compression}"


def ecritures(compression_retenue):
    """Toutes les dispositions à écrire, y compris la disposition finale si elle n'est pas en snappy."""
    liste = dict(ECRITURES)
    if compression_retenue != "snappy":
        liste[nom_mois_compact(compression_retenue)] = f"Parquet partitionné par mois, un fichier par mois, {compression_retenue}"
    return liste


def dossier(nom):
    return DOSSIERS.get(nom, nom)


def ecrire(df, racine, nom, p):
    chemin = f"{racine}/{dossier(nom)}"
    w = df
    if nom == "csv":
        (df.repartition(p["fichiers_csv"]).write.mode("overwrite")
           .option("header", True).option("timestampFormat", FORMAT_TS).csv(chemin))
    elif nom == "orc_snappy":
        df.write.mode("overwrite").option("compression", "snappy").orc(chemin)
    elif nom.startswith("parquet_mois"):
        compression = nom.split("_")[3] if nom.count("_") == 3 else "snappy"
        if "compact" in nom:
            w = df.repartition("annee_mois")      # un seul fichier par mois
        (w.write.mode("overwrite").partitionBy("annee_mois")
          .option("compression", compression).parquet(chemin))
    elif nom.startswith("parquet_"):
        df.write.mode("overwrite").option("compression", nom.split("_")[1]).parquet(chemin)
    else:
        raise ValueError(f"disposition inconnue : {nom}")


def typer(df):
    """Mêmes colonnes et mêmes types quelle que soit la source : CSV inféré, schéma explicite, Parquet, ORC.
    Seules les colonnes de l'indicateur sont gardées (Spark ne lit que celles-là dans les formats colonne)."""
    return df.select("order_id",
                     F.col("order_date").cast("date").alias("order_date"),
                     "product_id",
                     F.col("quantity").cast("int").alias("quantity"),
                     F.col("unit_price_eur").cast("decimal(12,2)").alias("unit_price_eur"),
                     "country", "status",
                     F.col("annee_mois").cast("string").alias("annee_mois"))


def lire(spark, racine, nom):
    chemin = f"{racine}/{dossier(nom)}"
    if nom == "csv_infer":
        # Version naïve : Spark lit tout le CSV une première fois pour deviner les types
        df = (spark.read.option("header", True).option("inferSchema", True)
              .option("timestampFormat", FORMAT_TS).csv(chemin))
    elif nom == "csv_schema":
        df = spark.read.option("header", True).option("timestampFormat", FORMAT_TS).schema(SCHEMA_CSV).csv(chemin)
    elif nom.startswith("orc"):
        df = spark.read.orc(chemin)
    else:
        df = spark.read.parquet(chemin)
    return typer(df)
