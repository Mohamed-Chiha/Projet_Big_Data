"""Lot 8 : lecture Spark sur YARN pendant la simulation de panne (appelé par simuler_panne_datanode.sh).

    spark-submit scripts/lire_pendant_panne.py generer hdfs://namenode:8020/tmp/lot8_panne/parquet
    spark-submit scripts/lire_pendant_panne.py compter hdfs://namenode:8020/tmp/lot8_panne/parquet

« generer » écrit un jeu Parquet de test (6 M lignes, 6 fichiers), puis le relit.
« compter » relit tout le jeu : nombre de lignes et empreinte du contenu (somme des hachages de
chaque ligne, indépendante de l'ordre de lecture). Mêmes valeurs avant, pendant et après la panne
= aucune donnée perdue ni altérée.
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F

action, dossier = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.appName(f"lot8_panne_{action}").getOrCreate()

if action == "generer":
    (spark.range(0, 6_000_000, numPartitions=6)
          .select(F.col("id").alias("order_id"),
                  F.format_string("P%05d", F.col("id") % 600).alias("product_id"),
                  (F.col("id") % 97 * 1.5).alias("montant"))
          .write.mode("overwrite").parquet(dossier))

debut = time.time()
df = spark.read.parquet(dossier)
r = df.agg(F.count("*").alias("lignes"), F.sum(F.xxhash64(*df.columns)).alias("empreinte")).first()
print(f"LECTURE_SPARK lignes={r['lignes']} empreinte={r['empreinte']} duree={time.time() - debut:.1f}s")
spark.stop()
