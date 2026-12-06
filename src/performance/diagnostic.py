"""Diagnostic du déséquilibre de clé (skew) : ratio entre la plus grosse part et la part médiane.

Deux niveaux, parce que seul le second fait ralentir un job :
- par clé       : combien de lignes pour chaque product_id (la donnée) ;
- par partition : combien de lignes reçoit chaque partition après redistribution par product_id,
                  comme le fait une jointure sort-merge (ce que Spark calcule réellement).
"""
import math
from statistics import median

from pyspark.sql import functions as F

from src.performance.indicateur import colonne_sel


def ratio_max_mediane(valeurs):
    valeurs = list(valeurs)
    m = median(valeurs)
    return max(valeurs) / m if m else float("inf")


def compteurs_par_cle(df, cle="product_id"):
    return {r[cle]: r["n"] for r in df.groupBy(cle).agg(F.count("*").alias("n")).collect()}


def cles_chaudes(compteurs, seuil):
    """Clés qui dépassent `seuil` fois la médiane (ex. 10 : dix fois plus de lignes qu'une clé ordinaire)."""
    m = median(compteurs.values())
    return sorted(k for k, n in compteurs.items() if n > seuil * m)


def tailles_partitions(df, colonnes, n_partitions):
    """Lignes reçues par chacune des n partitions quand on redistribue par `colonnes`
    (les partitions vides comptent pour 0, comme dans le calcul de la médiane d'un job)."""
    lignes = (df.repartition(n_partitions, *colonnes)
              .groupBy(F.spark_partition_id().alias("p"))
              .agg(F.count("*").alias("n")).collect())
    tailles = [r["n"] for r in lignes]
    return tailles + [0] * (n_partitions - len(tailles))


def facteur_salage(lignes_cle_max, mediane_partition, plafond):
    """Autant de sous-clés qu'il en faut pour qu'une sous-clé pèse à peu près une partition médiane.
    Le plafond borne la duplication de la petite table (une copie par sous-clé et par clé chaude)."""
    return max(2, min(plafond, math.ceil(lignes_cle_max / max(1, mediane_partition))))


def diagnostiquer(commandes, n_partitions, seuil, plafond):
    """Mesure le déséquilibre avant correction, et après salage des clés chaudes."""
    compteurs = compteurs_par_cle(commandes)
    chaudes = cles_chaudes(compteurs, seuil)
    avant = tailles_partitions(commandes, [F.col("product_id")], n_partitions)
    facteur = facteur_salage(max(compteurs.values()), median(avant), plafond)
    sale = commandes.withColumn("sel", colonne_sel(chaudes, facteur))
    apres = tailles_partitions(sale, [F.col("product_id"), F.col("sel")], n_partitions)
    cle_max = max(compteurs, key=compteurs.get)
    total = sum(compteurs.values())
    return {
        "lignes": total,
        "cles": len(compteurs),
        "cle_max": cle_max,
        "part_cle_max": compteurs[cle_max] / total,
        "mediane_par_cle": median(compteurs.values()),
        "ratio_par_cle": ratio_max_mediane(compteurs.values()),
        "cles_chaudes": chaudes,
        "partitions": n_partitions,
        "facteur_salage": facteur,
        "ratio_partitions_avant": ratio_max_mediane(avant),
        "ratio_partitions_apres_salage": ratio_max_mediane(apres),
        "plus_grosse_partition_avant": max(avant),
        "plus_grosse_partition_apres_salage": max(apres),
        "mediane_partition": median(avant),
    }
