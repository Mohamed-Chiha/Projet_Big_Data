"""Script exemple du lot 8 : le même code tourne en local et sur le cluster, seule la configuration change.

    # sur le cluster : Spark sur YARN, données dans HDFS (config/cluster.yaml)
    docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1
    # en local : Spark local, données sur le disque (config/local.yaml), dans le conteneur, sur un poste ou en CI
    PIPELINE_ENV=local bash scripts/lancer_job.sh src/exemple.py --jour J1

Il fait l'inventaire d'une livraison brute (fichiers, lignes, octets de chaque source) et l'écrit dans la
zone « exemples », hors du pipeline. Il montre le squelette de tous les jobs (src/common) :
configuration, chemins, session Spark, journal, table d'audit, code retour. Rien n'y désigne une machine.
"""
import argparse

from pyspark.sql import functions as F

from src.common.config import chemin
from src.common.execution import ajouter_option_env, lancer_job

SOURCES = ["commandes", "produits", "clients", "logs_web"]
SCHEMA = "jour string, source string, fichiers long, lignes long, octets long"


def inventorier(spark, dossier):
    """Nombre de fichiers, de lignes et d'octets d'un dossier de fichiers texte, en un seul passage."""
    return (spark.read.text(dossier)
            # input_file_name() est non déterministe : Spark le refuse dans un agrégat, d'où la colonne
            .withColumn("fichier", F.input_file_name())
            .agg(F.countDistinct("fichier").alias("fichiers"),
                 F.count("*").alias("lignes"),
                 F.sum(F.octet_length("value") + 1).alias("octets"))   # + 1 : le saut de ligne
            .first())


def lancer(spark, conf, suivi, jour):
    inventaire = []
    for source in SOURCES:
        with suivi.etape(source, bloquante=False) as e:
            r = inventorier(spark, chemin(conf, "raw", f"{jour}/{source}"))
            e.compter(lues=r["lignes"])
            e.message = f"{r['fichiers']} fichier(s), {r['octets']} octets"
            inventaire.append((jour, source, r["fichiers"], r["lignes"], r["octets"]))

    with suivi.etape("ecriture") as e:
        sortie = chemin(conf, "exemples", "inventaire_livraisons")
        if not inventaire:
            e.ecart("aucune source lue : rien à écrire")
            return
        (spark.createDataFrame(inventaire, SCHEMA)
              .coalesce(1).write.mode("overwrite").partitionBy("jour").parquet(sortie))
        e.compter(ecrites=len(inventaire))
        e.message = sortie


def main():
    parser = ajouter_option_env(argparse.ArgumentParser(description=__doc__.splitlines()[0]))
    parser.add_argument("--jour", required=True, help="J1, J2 ou J3")
    args = parser.parse_args()
    lancer_job("exemple", args.jour, lambda spark, conf, suivi: lancer(spark, conf, suivi, args.jour),
               env=args.env)


if __name__ == "__main__":
    main()
