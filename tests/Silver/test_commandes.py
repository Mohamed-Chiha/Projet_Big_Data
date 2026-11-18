from decimal import Decimal

import pytest

from src.common.qualite import appliquer_regles, separer
from src.silver.commandes import colonnes_inconnues, dedupliquer, enrichir, normaliser, regles

COLS = ["order_id", "order_ts", "customer_id", "product_id", "quantity", "unit_price_eur",
        "country", "warehouse_id", "channel", "status",
        "_corrupt_record", "ingest_date", "source_file", "ingest_ts"]


def commande(**kw):
    base = dict(order_id="ORD0000000001", order_ts="2026-01-13T14:16:49", customer_id="C0000835",
                product_id="P00042", quantity="2", unit_price_eur="43.62", country="BE",
                warehouse_id="WH-BE-01", channel="web", status="SHIPPED", _corrupt_record=None,
                ingest_date="J1", source_file="f1", ingest_ts=None)
    base.update(kw)
    return tuple(base[c] for c in COLS)


def traiter(df_texte, *lignes):
    df = normaliser(df_texte(COLS, list(lignes)))
    valides, rejets = separer(appliquer_regles(df, regles("2026-01-01", "2026-02-01")))
    propres, doublons = dedupliquer(valides)
    return propres, rejets, doublons


def motifs(df_texte, **kw):
    _, rejets, _ = traiter(df_texte, commande(**kw))
    r = rejets.first()
    return r["motifs_rejet"] if r else []


def test_commande_valide(df_texte):
    assert motifs(df_texte) == []


@pytest.mark.parametrize("champs, motif", [
    ({"_corrupt_record": "ORD1;2026-01-15"}, "ligne_malformee"),
    ({"order_ts": "hier"}, "order_ts_invalide"),
    ({"order_ts": "N/A"}, "order_ts_invalide"),
    ({"order_ts": "2030-01-29T16:47:53"}, "order_ts_hors_periode"),
    ({"order_ts": "2025-12-31T23:59:59"}, "order_ts_hors_periode"),
    ({"customer_id": ""}, "client_manquant"),
    ({"product_id": "P995038"}, "product_id_invalide"),
    ({"quantity": "2 pcs"}, "quantite_invalide"),
    ({"quantity": "abc"}, "quantite_invalide"),
    ({"quantity": "0"}, "quantite_invalide"),
    ({"quantity": "-4"}, "quantite_invalide"),
    ({"unit_price_eur": ""}, "prix_invalide"),
    ({"unit_price_eur": "-21.04"}, "prix_invalide"),
    ({"country": "Atlantide", "warehouse_id": "?"}, "pays_inconnu"),
    ({"status": "LOST"}, "statut_inconnu"),
    ({"channel": "fax"}, "canal_inconnu"),
])
def test_chaque_motif_de_rejet(df_texte, champs, motif):
    assert motif in motifs(df_texte, **champs)


def test_plusieurs_motifs_sur_une_ligne(df_texte):
    assert set(motifs(df_texte, quantity="abc", unit_price_eur="")) == {"quantite_invalide", "prix_invalide"}


@pytest.mark.parametrize("champs", [
    {"order_ts": "2026-01-13 14:16:49"}, {"order_ts": "13/01/2026 14:16:49"},
    {"order_ts": "1768310209000"}, {"status": "completed"}, {"country": " fr "},
    {"country": "France"}, {"order_ts": "2026-01-31T23:59:59"},
])
def test_valeurs_corrigees_et_non_rejetees(df_texte, champs):
    assert motifs(df_texte, **champs) == []


def test_pays_deduit_de_l_entrepot(df_texte):
    propres, _, _ = traiter(df_texte, commande(country="", warehouse_id="WH-DE-02"))
    assert propres.first()["country"] == "DE"


def test_doublon_exact(df_texte):
    propres, rejets, doublons = traiter(df_texte, commande(), commande())
    assert (propres.count(), rejets.count(), doublons.count()) == (1, 0, 1)


def test_conflit_de_statut_le_plus_avance_gagne(df_texte):
    propres, _, doublons = traiter(df_texte, commande(status="COMPLETED"), commande(status="CANCELLED"))
    assert propres.first()["status"] == "CANCELLED" and doublons.count() == 1


def test_egalite_propres_rejets_doublons_total(df_texte):
    lignes = [commande(order_id="ORD1"), commande(order_id="ORD2"), commande(order_id="ORD2"),
              commande(order_id="ORD3", quantity="abc"),
              commande(order_id="ORD4", _corrupt_record="ORD4;x")]
    propres, rejets, doublons = traiter(df_texte, *lignes)
    assert (propres.count(), rejets.count(), doublons.count()) == (2, 2, 1)
    assert propres.count() + rejets.count() + doublons.count() == len(lignes)


def test_enrichissement(spark, df_texte):
    propres, _, _ = traiter(df_texte, commande(customer_id="C9999999", quantity="250"))
    produits = spark.createDataFrame([("P00042",), ("P00042",)], "product_id string")
    clients = spark.createDataFrame([("C0000835",)], "customer_id string")
    r = enrichir(propres, produits, clients).first()
    assert r["fk_produit_ok"] is True and r["fk_client_ok"] is False
    assert r["flag_quantite_atypique"] is True
    assert r["montant_ligne"] == Decimal("10905.00")          # 250 × 43,62


def test_nouvelle_colonne_detectee(df_texte):
    df = df_texte(COLS + ["currency"], [commande() + ("EUR",)])
    assert colonnes_inconnues(df) == ["currency"]