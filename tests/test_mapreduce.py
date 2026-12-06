import subprocess
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

from pyspark.sql import functions as F

from src.bronze.ingestion import lire_brut
from src.mapreduce.ca_pays_spark import calculer, resumer

DOSSIER = Path(__file__).resolve().parents[1] / "src" / "mapreduce"
ENTETE = "order_id,order_ts,customer_id,product_id,quantity,unit_price_eur,country,warehouse_id,channel,status"
LIGNES = [
    "ORD1,2026-01-13T14:16:49,C1,P00042,6,43.62,BE,WH-BE-01,web,SHIPPED",
    "ORD2,2026-01-13 10:00:00,C2,P00001,2,10.005,fr,WH-FR-01,edi,completed",
    "ORD3,14/01/2026 09:00:00,C3,P00001,1,100,,WH-DE-02,web,COMPLETED",
    "ORD4,1768381200000,C4,P00002,3,20.00, France ,WH-FR-01,partenaire,COMPLETED",
    "ORD5,2026-01-15T10:00:00,C5,P00003,1,50.00,FR,WH-FR-01,web,CANCELLED",
    "ORD6;2026-01-15T10:00:00;C6;P00003;1;50.00;FR;WH-FR-01;web;COMPLETED",
    "ORD7,2026-01-15T10:00:00,C7,P00003,9 pcs,50.00,FR,WH-FR-01,web,COMPLETED",
    "ORD8,2026-01-15T10:00:00,C8,P00003,1,-5.00,FR,WH-FR-01,web,COMPLETED",
    "ORD9,2026-02-01T00:00:00,C9,P00003,1,5.00,FR,WH-FR-01,web,COMPLETED",
    "ORD10,hier,C10,P00003,1,5.00,FR,WH-FR-01,web,COMPLETED",
    "ORD11,2026-01-15T10:00:00,,P00003,1,5.00,FR,WH-FR-01,web,COMPLETED",
    "ORD12,2026-01-15T10:00:00,C12,P0003,1,5.00,FR,WH-FR-01,web,COMPLETED",
    "ORD13,2026-01-15T10:00:00,C13,P00003,1,5.00,FR,WH-FR-01,web,COMPLETED,EXTRA,42",
    "ORD14,2026-01-15T10:00:00,C14,P00003,1,5.00,Atlantide,WH-XX,web,COMPLETED",
    "ORD15,2026-01-15T10:00:00,C15,P00003,1,5.00,FR,WH-FR-01,fax,COMPLETED",
]


def mapreduce(lignes):
    """Simule Hadoop : map, tri par clé, reduce. Renvoie (CA par pays, compteurs)."""
    entree = "\n".join([ENTETE] + lignes + [""]) + "\n"
    m = subprocess.run([sys.executable, str(DOSSIER / "mapper.py"), "2026-01-01", "2026-02-01"],
                       input=entree, capture_output=True, text=True, encoding="utf-8", check=True)
    r = subprocess.run([sys.executable, str(DOSSIER / "reducer.py")],
                       input="".join(sorted(m.stdout.splitlines(keepends=True))),
                       capture_output=True, text=True, check=True)
    ca = {p: Decimal(v) for p, v in (l.split("\t") for l in r.stdout.splitlines())}
    compteurs = Counter()
    for l in m.stderr.splitlines():
        if l.startswith("reporter:counter:"):
            _, nom, n = l.split(",")
            compteurs[nom] += int(n)
    return ca, compteurs


def test_mapper_compteurs():
    ca, c = mapreduce(LIGNES)
    assert c["lignes_lues"] == 15 and c["entetes"] == 1 and c["lignes_vides"] == 1
    assert c["lignes_valides"] == 5 and c["commandes_annulees"] == 1
    assert {k: v for k, v in c.items() if k.startswith("rejet_")} == {
        "rejet_ligne_malformee": 2, "rejet_quantite_invalide": 1, "rejet_prix_invalide": 1,
        "rejet_order_ts_hors_periode": 1, "rejet_order_ts_invalide": 1, "rejet_client_manquant": 1,
        "rejet_product_id_invalide": 1, "rejet_pays_inconnu": 1, "rejet_canal_inconnu": 1}
    # 10.005 arrondi à 10.01 comme le cast decimal(12,2) de Spark ; pays déduit de WH-DE-02
    assert ca == {"BE": Decimal("261.72"), "FR": Decimal("80.02"), "DE": Decimal("100.00")}


def test_spark_identique_a_mapreduce(spark, ecrire):
    chemin = ecrire("commandes", {"part-1.csv": "\n".join([ENTETE] + LIGNES) + "\n"})
    brut = lire_brut(spark, chemin, "csv").withColumn("source_file", F.input_file_name()) \
        .withColumn("ingest_date", F.lit("J1"))
    compteurs, ca = resumer(calculer(brut, "2026-01-01", "2026-02-01").collect())
    ca_mr, c_mr = mapreduce(LIGNES)
    assert ca == ca_mr
    assert compteurs == {k: v for k, v in c_mr.items() if k not in ("entetes", "lignes_vides")}
