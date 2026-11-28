from datetime import date, datetime, timedelta
from decimal import Decimal as D

import pytest

from src.gold import dimensions as DIM
from src.gold import indicateurs as K
from src.gold.faits import fait_ventes

SCHEMA_CMD = ("order_id string, order_ts timestamp, order_date date, customer_id string, "
              "product_id string, quantity int, unit_price_eur decimal(12,2), "
              "montant_ligne decimal(23,2), country string, warehouse_id string, channel string, "
              "status string, fk_produit_ok boolean, fk_client_ok boolean, "
              "flag_quantite_atypique boolean, ingest_date string")
SCHEMA_PROD = ("product_sk long, product_id string, product_name string, family string, "
               "category string, unit_price_eur decimal(12,2), valid_from date, valid_to date, "
               "is_current boolean, version int, extracted_at timestamp, livraison string")


def commande(order_id, jour=date(2026, 1, 8), product_id="P00042", prix="49.22", quantite=2,
             pays="FR", canal="web", statut="COMPLETED", client="C0000001"):
    p = D(prix)
    return (order_id, datetime.combine(jour, datetime.min.time()) + timedelta(hours=10), jour,
            client, product_id, quantite, p, p * quantite, pays, "WH-FR-01", canal, statut,
            True, True, False, "J1")


@pytest.fixture
def produits(spark):
    return spark.createDataFrame([
        (11, "P00042", "Goulotte", "Câblage", "Goulotte", D("49.22"), date(2025, 10, 1), date(2026, 1, 9), False, 1, None, "J1"),
        (12, "P00042", "Goulotte", "Câblage", "Goulotte", D("43.62"), date(2026, 1, 9), None, True, 2, None, "J1"),
        (21, "P00001", "Thermostat", "Domotique", "Thermostat", D("100.00"), date(2025, 10, 1), None, True, 1, None, "J1"),
    ], SCHEMA_PROD)


@pytest.fixture
def dim_p(spark, produits):
    return DIM.dim_produit(spark, produits)


def construire_fait(spark, dim_p, *lignes):
    return fait_ventes(spark.createDataFrame(list(lignes), SCHEMA_CMD), dim_p)


# ---------- Dimensions ----------

def test_dim_date(spark):
    d = {r["date"]: r for r in DIM.dim_date(spark, "2026-01-01", "2026-01-31").collect()}
    assert len(d) == 31
    samedi = d[date(2026, 1, 3)]
    assert samedi["date_key"] == 20260103 and samedi["nom_jour"] == "samedi" and samedi["est_weekend"]
    assert d[date(2026, 1, 5)]["jour_semaine"] == 1 and not d[date(2026, 1, 5)]["est_weekend"]


def test_dim_produit_contient_le_membre_inconnu(dim_p):
    assert dim_p.count() == 4
    assert dim_p.filter("product_sk = -1").first()["product_name"] == "Produit inconnu"


def test_dim_pays(spark):
    assert DIM.dim_pays(spark).count() == 10


# ---------- Table de faits ----------

def test_prix_catalogue_applicable_a_la_date_de_commande(spark, dim_p):
    f = {r["order_id"]: r for r in construire_fait(
        spark, dim_p,
        commande("O1", jour=date(2026, 1, 8), prix="49.22"),
        commande("O2", jour=date(2026, 1, 9), prix="43.62")).collect()}
    assert (f["O1"]["product_sk"], f["O1"]["prix_catalogue_eur"]) == (11, D("49.22"))
    assert (f["O2"]["product_sk"], f["O2"]["prix_catalogue_eur"]) == (12, D("43.62"))


def test_produit_inconnu_rattache_au_membre_inconnu(spark, dim_p):
    r = construire_fait(spark, dim_p, commande("O3", product_id="P00999")).first()
    assert r["product_sk"] == -1 and r["prix_catalogue_eur"] is None


def test_commande_avant_la_premiere_version(spark, dim_p):
    r = construire_fait(spark, dim_p, commande("O4", jour=date(2025, 9, 15))).first()
    assert r["product_sk"] == -1 and r["prix_catalogue_eur"] is None


def test_product_sk_negatif_est_un_produit_connu(spark):
    # En silver, product_sk vient de xxhash64 : il est négatif pour environ un produit sur deux
    sk = -4956596098885394036
    produits = spark.createDataFrame([
        (sk, "P00004", "Câble", "Câblage", "Câble", D("10.00"), date(2025, 10, 1), None, True, 1, None, "J1"),
    ], SCHEMA_PROD)
    dim = DIM.dim_produit(spark, produits)
    r = construire_fait(spark, dim, commande("O5", product_id="P00004", prix="10.00")).first()
    assert r["product_sk"] == sk and r["prix_catalogue_eur"] == D("10.00")
    top = K.top_produits_par_pays(construire_fait(spark, dim, commande("O6", product_id="P00004", prix="10.00")), dim, 5).first()
    assert top["product_name"] == "Câble"


def test_aucune_ligne_dupliquee_ni_perdue(spark, dim_p):
    lignes = [commande(f"O{i}", jour=date(2026, 1, 1) + timedelta(days=i)) for i in range(20)]
    assert construire_fait(spark, dim_p, *lignes).count() == 20


# ---------- Indicateurs ventes ----------

def test_ca_hors_commandes_annulees(spark, dim_p):
    f = construire_fait(spark, dim_p, commande("O1"), commande("O2", statut="CANCELLED"),
                        commande("O3", statut="RETURNED"))
    r = K.ca_jour_pays(f).first()
    assert r["nb_commandes"] == 2 and r["ca_eur"] == D("196.88")      # 2 × 98,44


def test_top_n_par_pays(spark, dim_p):
    f = construire_fait(spark, dim_p,
                        commande("O1", product_id="P00001", prix="100.00", quantite=3),
                        commande("O2", product_id="P00042", prix="49.22", quantite=4),
                        commande("O3", product_id="P00007", prix="10.00", quantite=1),
                        commande("O4", product_id="P00007", prix="10.00", quantite=1, pays="DE"))
    top = K.top_produits_par_pays(f, dim_p, 2)
    fr = [(r["rang"], r["product_id"]) for r in top.filter("code_pays = 'FR'").orderBy("rang").collect()]
    assert fr == [(1, "P00001"), (2, "P00042")]
    assert top.filter("code_pays = 'DE'").count() == 1


def test_moyenne_mobile_7_jours(spark, dim_p):
    # Jour j (1 à 8) : CA = 10 × j
    lignes = [commande(f"O{j}", jour=date(2026, 1, j), product_id="P00007", prix="10.00", quantite=j)
              for j in range(1, 9)]
    mm = {r["order_date"].day: r["ca_moyenne_mobile_eur"]
          for r in K.ca_moyenne_mobile(construire_fait(spark, dim_p, *lignes),
                                       DIM.dim_date(spark, "2026-01-01", "2026-01-31"), 7).collect()}
    assert mm[6] is None                     # fenêtre incomplète
    assert mm[7] == D("40.00")               # moyenne de 10 à 70
    assert mm[8] == D("50.00")               # moyenne de 20 à 80


def test_remise_par_famille(spark, dim_p):
    f = construire_fait(spark, dim_p,
                        commande("O1", jour=date(2026, 1, 8), prix="49.22", quantite=2),   # au prix catalogue
                        commande("O2", jour=date(2026, 1, 10), prix="40.00", quantite=1))  # catalogue 43,62
    r = K.remise_par_famille(f, dim_p).filter("family = 'Câblage'").first()
    # (1 - 138,44 / 142,06) × 100 = 2,55 %
    assert float(r["remise_pct"]) == pytest.approx(2.55) and r["nb_lignes_remisees"] == 1
    assert r["nb_lignes_au_dessus_catalogue"] == 0


def test_annulation_par_canal(spark, dim_p):
    f = construire_fait(spark, dim_p, commande("O1"), commande("O2"), commande("O3"),
                        commande("O4", statut="CANCELLED"), commande("O5", canal="edi", statut="RETURNED"))
    t = {r["channel"]: r for r in K.annulation_par_canal(f).collect()}
    assert t["web"]["taux_annulation_pct"] == 25.0 and t["edi"]["taux_retour_pct"] == 100.0


def test_ca_par_segment_client_inconnu(spark, dim_p):
    f = construire_fait(spark, dim_p, commande("O1", client="C0000001"), commande("O2", client="C9999999"))
    clients = spark.createDataFrame([("C0000001", "PME")], "customer_id string, segment string")
    s = {r["segment"]: r["nb_commandes"] for r in K.ca_par_segment(f, clients).collect()}
    assert s == {"PME": 1, "Client inconnu": 1}


# ---------- Indicateurs web ----------

SCHEMA_LOGS = "ts timestamp, log_date date, statut int, temps_reponse_ms int"


def test_taux_erreurs_par_jour(spark):
    t = datetime(2026, 1, 7, 10, 0)
    statuts = [404] + [500] * 2 + [200] * 7
    logs = spark.createDataFrame([(t, t.date(), s, 100) for s in statuts], SCHEMA_LOGS)
    r = K.erreurs_web_jour(logs).first()
    assert (r["nb_requetes"], r["taux_404_pct"], r["taux_500_pct"]) == (10, 10.0, 20.0)


def test_detection_incident(spark):
    lignes = []
    for h in range(20):                                    # 20 heures normales
        t = datetime(2026, 1, 7, 0) + timedelta(hours=h)
        lignes += [(t, t.date(), 200, 100)] * 50
    pic = datetime(2026, 1, 7, 20)                         # 1 heure en incident
    lignes += [(pic, pic.date(), 500, 1000)] * 10 + [(pic, pic.date(), 200, 1000)] * 40
    inc = K.incidents_web(spark.createDataFrame(lignes, SCHEMA_LOGS), 3, 5)
    alertes = inc.filter("est_incident").collect()
    assert len(alertes) == 1 and alertes[0]["nb_5xx"] == 10