from datetime import date

from pyspark.sql import functions as F

from src.common.qualite import appliquer_regles, separer
from src.silver.logs_web import normaliser, regles

COLS = ["value", "ingest_date", "source_file", "ingest_ts"]
LIGNE = ('203.0.113.12 - - [07/Jan/2026:14:21:03 +0100] "GET /catalogue/produit/P00042 HTTP/1.1" '
         '500 5123 "-" "Mozilla/5.0 (X11; Linux x86_64)" 84')


def traiter(df_texte, *valeurs):
    df = df_texte(COLS, [(v, "J1", "f", None) for v in valeurs])
    return separer(appliquer_regles(normaliser(df, "sel-de-test"), regles()))


def test_ligne_valide(df_texte):
    valides, rejets = traiter(df_texte, LIGNE)
    r = valides.select("*", F.date_format("ts", "yyyy-MM-dd HH:mm:ss").alias("heure")).first()
    assert rejets.count() == 0
    assert (r["statut"], r["octets"], r["temps_reponse_ms"]) == (500, 5123, 84)
    assert r["heure"] == "2026-01-07 14:21:03" and r["log_date"] == date(2026, 1, 7)
    assert r["url"] == "/catalogue/produit/P00042"
    assert "ip" not in valides.columns and len(r["ip_hash"]) == 64


def test_octets_tiret(df_texte):
    valides, _ = traiter(df_texte, LIGNE.replace(" 5123 ", " - "))
    assert valides.first()["octets"] is None


def test_lignes_malformees(df_texte):
    valides, rejets = traiter(df_texte, "", "192.0.2.7 - - [01/Jan/2026:", LIGNE)
    assert valides.count() == 1 and rejets.count() == 2
    assert {tuple(r["motifs_rejet"]) for r in rejets.collect()} == {("ligne_log_malformee",)}

def test_horodatage_iso_sans_fuseau_recupere(df_texte):
    ligne = LIGNE.replace("[07/Jan/2026:14:21:03 +0100]", "[2026-01-07 14:21:03]")
    valides, rejets = traiter(df_texte, ligne)
    assert rejets.count() == 0
    assert valides.select(F.date_format("ts", "yyyy-MM-dd HH:mm:ss")).first()[0] == "2026-01-07 14:21:03"