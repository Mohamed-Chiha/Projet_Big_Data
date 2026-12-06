"""Version Spark du calcul du lot 6 : chiffre d'affaires par pays + compteurs de lignes invalides.

Même calcul que mapper.py / reducer.py : règles du silver, premier motif de rejet,
pas de dédoublonnage, CA = quantité x prix facturé hors commandes annulées.
--entree raw    lit le CSV brut, comme MapReduce (comparaison à armes égales)
--entree bronze lit le Parquet du bronze : Spark ne lit que les colonnes utiles

Usage : voir scripts/lancer_lot6.sh
"""
import argparse
import json
import time
import urllib.request

from pyspark.sql import functions as F

from src.bronze.ingestion import lire_brut
from src.common.config import charger_config, chemin
from src.common.qualite import appliquer_regles
from src.common.spark import creer_session
from src.silver.commandes import normaliser, regles


def lire(spark, conf, entree, jour, racine=""):
    """racine : jeu de mesure agrandi (/tmp/bench, voir agrandir_jeu_lot6.sh) au lieu de /raw et /bronze."""
    base = f"{conf['stockage']}{racine}"
    if entree == "raw":
        return lire_brut(spark, f"{base}/raw/{jour}/commandes", "csv") \
            .withColumn("ingest_date", F.lit(jour)).withColumn("source_file", F.input_file_name())
    table = f"{base}/bronze/commandes" if racine else chemin(conf, "bronze", "commandes")
    return spark.read.parquet(table).filter(F.col("ingest_date") == jour)


def calculer(brut, debut, fin):
    """Un seul passage sur les données : regroupement par (motif, pays, annulée)."""
    tag = appliquer_regles(normaliser(brut), regles(debut, fin))
    motif = F.col("motifs_rejet")[0]
    annulee = F.col("status") == "CANCELLED"
    return (tag.groupBy(motif.alias("motif"),
                        F.when(motif.isNull() & ~annulee, F.col("country")).alias("pays"),
                        F.when(motif.isNull(), annulee).alias("annulee"))
            .agg(F.count("*").alias("lignes"),
                 F.sum(F.col("quantity") * F.col("unit_price_eur")).alias("ca")))


def resumer(lignes):
    compteurs, ca = {"lignes_lues": 0, "lignes_valides": 0, "commandes_annulees": 0}, {}
    for r in lignes:
        compteurs["lignes_lues"] += r["lignes"]
        if r["motif"]:
            compteurs[f"rejet_{r['motif']}"] = compteurs.get(f"rejet_{r['motif']}", 0) + r["lignes"]
            continue
        compteurs["lignes_valides"] += r["lignes"]
        if r["annulee"]:
            compteurs["commandes_annulees"] += r["lignes"]
        else:
            ca[r["pays"]] = r["ca"]
    return compteurs, ca


def metriques_lecture(spark):
    """Lignes et octets lus par les stages, d'après l'API REST de l'interface Spark."""
    sc = spark.sparkContext
    try:
        url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"
        stages = json.load(urllib.request.urlopen(url, timeout=10))
        return (sum(s["inputRecords"] for s in stages), sum(s["inputBytes"] for s in stages))
    except Exception as e:   # noqa: BLE001 : la mesure est un bonus, pas une condition
        print(f"[INFO] métriques de lecture indisponibles : {e}")
        return None, None


def lire_mapreduce(spark, dossier):
    try:
        lignes = spark.read.text(dossier).collect()
    except Exception:        # noqa: BLE001
        return None
    return {p: float(v) for p, v in (r["value"].split("\t") for r in lignes)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jour", default="J1")
    parser.add_argument("--entree", choices=["raw", "bronze"], default="raw")
    parser.add_argument("--racine", default="", help="ex. /tmp/bench")
    args = parser.parse_args()

    conf = charger_config()
    spark = creer_session(f"lot6_ca_pays_spark_{args.entree}", conf)
    periode = conf["livraisons"][args.jour]
    sortie = f"{conf['stockage']}{args.racine or conf['mapreduce']['sortie']}"

    t0 = time.time()
    brut = lire(spark, conf, args.entree, args.jour, args.racine)
    lignes = calculer(brut, periode["debut"], periode["fin"]).collect()
    duree = time.time() - t0
    compteurs, ca = resumer(lignes)
    lus, octets = metriques_lecture(spark)

    (spark.createDataFrame(sorted(ca.items()), "pays string, ca_eur decimal(38,2)")
          .coalesce(1).write.mode("overwrite").parquet(f"{sortie}/ca_pays_spark_{args.entree}"))

    print(f"\nCalcul Spark ({args.entree}) : {duree:.1f} s, {lus} enregistrements et {octets} octets lus")
    for nom in sorted(compteurs):
        print(f"  {nom:<30} {compteurs[nom]:>10}")

    mr = lire_mapreduce(spark, f"{sortie}/ca_pays_mapreduce")
    print(f"\n  {'pays':<6} {'Spark':>16} {'MapReduce':>16}")
    for p in sorted(ca):
        v_mr = mr.get(p) if mr else None
        print(f"  {p:<6} {float(ca[p]):>16.2f} " + (f"{v_mr:>16.2f}" if v_mr is not None else f"{'-':>16}"))
    if mr is not None:
        ecarts = [p for p in set(ca) | set(mr) if abs(float(ca.get(p) or 0) - mr.get(p, 0)) > 0.005]
        print(f"\n[{'OK' if not ecarts else 'KO'}] CA par pays identique à MapReduce"
              + (f" (écarts : {sorted(ecarts)})" if ecarts else ""))
    spark.stop()


if __name__ == "__main__":
    main()
