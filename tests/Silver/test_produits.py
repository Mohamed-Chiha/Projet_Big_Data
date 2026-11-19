from datetime import date
from decimal import Decimal

from pyspark.sql import functions as F

from src.common.qualite import appliquer_regles, separer
from src.silver.produits import construire_scd2, dedupliquer, normaliser, regles

COLS = ["product_id", "product_name", "family", "category", "unit_price_eur", "updated_at",
        "extracted_at", "_corrupt_record", "ingest_date", "source_file", "ingest_ts"]


def produit(**kw):
    base = dict(product_id="P00042", product_name="Goulotte CAB-5875", family="Câblage",
                category="Goulotte", unit_price_eur="49.22", updated_at="2025-10-01",
                extracted_at="2026-02-01T02:44:00", _corrupt_record=None, ingest_date="J1",
                source_file="f", ingest_ts=None)
    base.update(kw)
    return tuple(base[c] for c in COLS)


def preparer(df_texte, *lignes):
    return separer(appliquer_regles(normaliser(df_texte(COLS, list(lignes))), regles()))


def scd2(df_texte, *lignes):
    valides, _ = preparer(df_texte, *lignes)
    return construire_scd2(dedupliquer(valides)[0])


def test_famille_normalisee(df_texte):
    valides, _ = preparer(df_texte, produit(family="  DOMOTIQUE "))
    assert valides.first()["family"] == "Domotique"


def test_prix_virgule_accepte_et_prix_negatif_rejete(df_texte):
    valides, rejets = preparer(df_texte, produit(unit_price_eur="205,16"),
                               produit(product_id="P00001", unit_price_eur="-34.69"))
    assert valides.first()["unit_price_eur"] == Decimal("205.16")
    assert rejets.first()["motifs_rejet"] == ["prix_invalide"]


def test_ligne_malformee_rejetee(df_texte):
    _, rejets = preparer(df_texte, produit(_corrupt_record="P00042;Goulotte"))
    assert "ligne_malformee" in rejets.first()["motifs_rejet"]


def test_meme_date_extraction_la_plus_recente_gagne(df_texte):
    valides, _ = preparer(df_texte,
                          produit(product_id="P00168", unit_price_eur="66.62", extracted_at="2026-01-31T20:19:00"),
                          produit(product_id="P00168", unit_price_eur="82.62", extracted_at="2026-02-01T02:19:00"))
    versions, doublons = dedupliquer(valides)
    assert versions.count() == 1 and doublons.count() == 1
    assert versions.first()["unit_price_eur"] == Decimal("82.62")


def test_scd2_deux_versions(df_texte):
    lignes = scd2(df_texte, produit(), produit(unit_price_eur="43.62", updated_at="2026-01-09")).collect()
    v = {r["version"]: r for r in lignes}
    assert v[1]["valid_to"] == date(2026, 1, 9) and v[1]["is_current"] is False
    assert v[2]["valid_to"] is None and v[2]["is_current"] is True
    assert v[1]["product_sk"] != v[2]["product_sk"]


def test_une_seule_version_est_courante(df_texte):
    lignes = scd2(df_texte, produit()).collect()
    assert len(lignes) == 1 and lignes[0]["is_current"] and lignes[0]["version"] == 1


def test_delta_j2_ferme_la_version_courante(df_texte):
    courantes = (scd2(df_texte, produit(),
                      produit(unit_price_eur="45.00", updated_at="2026-02-15", ingest_date="J2"))
                 .filter("is_current").collect())
    assert len(courantes) == 1 and courantes[0]["livraison"] == "J2"


def test_prix_applicable_a_la_date_de_commande(spark, df_texte):
    s = scd2(df_texte, produit(), produit(unit_price_eur="43.62", updated_at="2026-01-09"))
    cmd = spark.createDataFrame([("P00042", date(2026, 1, 8)), ("P00042", date(2026, 1, 9))],
                                "product_id string, order_date date")
    cond = ((cmd.product_id == s.product_id) & (s.valid_from <= cmd.order_date)
            & (cmd.order_date < F.coalesce(s.valid_to, F.lit("9999-12-31").cast("date"))))
    prix = {r[0]: r[1] for r in cmd.join(s, cond).select(cmd.order_date, s.unit_price_eur).collect()}
    assert prix == {date(2026, 1, 8): Decimal("49.22"), date(2026, 1, 9): Decimal("43.62")}