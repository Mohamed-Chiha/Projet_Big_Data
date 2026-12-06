"""Pipeline complet en environnement local sur la livraison de démonstration (tests/donnees/J1).

Bronze, silver et gold tournent avec le code des jobs (lancer), la configuration locale, le journal
et la table d'audit : c'est le même code que sur le cluster, seul le stockage change. Les comptes
attendus découlent des règles métier, détaillées ligne par ligne dans tests/donnees/README.md.
"""
import copy
import shutil
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from src import exemple
from src.bronze import ingestion as bronze
from src.common.audit import Suivi
from src.common.config import chemin, normaliser_stockage
from src.common.journal import creer_journal
from src.gold import run_gold as gold
from src.silver import run_silver as silver
from tests import dictionnaire as D

LIVRAISON = Path(__file__).parent / "donnees" / "J1"


def executer(spark, conf, job, jour, corps):
    journal = creer_journal(job, conf)
    with Suivi(spark, conf, job, jour, journal) as suivi:
        corps(spark, conf, suivi)
    return suivi


@pytest.fixture(scope="module")
def lac(spark, conf_locale, tmp_path_factory):
    """Lac local : la livraison est copiée dans raw/J1, puis bronze, silver et gold tournent une fois."""
    racine = tmp_path_factory.mktemp("lac")
    shutil.copytree(LIVRAISON, racine / "raw" / "J1")
    conf = copy.deepcopy(conf_locale)
    conf["stockage"] = normaliser_stockage(racine)
    conf["journal"]["dossier"] = str(racine / "logs")
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("PSEUDO_SALT", "sel-de-test")
        executer(spark, conf, "bronze", "J1", lambda s, c, su: bronze.lancer(s, c, "J1", su))
        executer(spark, conf, "silver", "J1", lambda s, c, su: silver.lancer(s, c, "J1", su))
        executer(spark, conf, "gold", "toutes", gold.lancer)
    lire = lambda zone, table="": spark.read.parquet(chemin(conf, zone, table))   # noqa: E731
    return {"conf": conf, "racine": racine, "lire": lire}


def audit(lac, job):
    return {r["etape"]: r for r in lac["lire"]("audit").filter(F.col("job") == job).collect()}


def test_toutes_les_etapes_sont_ok(lac):
    lignes = lac["lire"]("audit").collect()
    assert [(r["job"], r["etape"], r["message"]) for r in lignes if r["statut"] != "OK"] == []
    par_job = {j: {r["etape"] for r in lignes if r["job"] == j} for j in ("bronze", "silver", "gold")}
    assert par_job["bronze"] == par_job["silver"] == {"commandes", "produits", "clients", "logs_web"}
    assert {"dim_date", "dim_produit", "dim_client", "dim_pays", "fait_ventes"} <= par_job["gold"]
    assert len(par_job["gold"]) == 13                         # 4 dimensions, 1 table de faits, 8 indicateurs


@pytest.mark.parametrize("table, lues, detail", [
    ("commandes", 19, "dont 1 mal formées ; 1 lignes vides ignorées"),
    ("produits", 9, "dont 0 mal formées ; 0 lignes vides ignorées"),
    ("clients", 8, "dont 0 mal formées ; 0 lignes vides ignorées"),
    ("logs_web", 8, None),
])
def test_bronze_sans_perte(lac, table, lues, detail):
    ligne = audit(lac, "bronze")[table]
    assert (ligne["lignes_lues"], ligne["lignes_ecrites"]) == (lues, lues)
    assert ligne["message"] == detail


@pytest.mark.parametrize("table, lues, propres, rejets, doublons", [
    ("produits", 9, 6, 2, 1),       # P0006 mal codé, prix négatif ; P00005 extrait deux fois
    ("clients", 8, 6, 1, 1),        # C000007 mal codé ; ancienne version de C0000003
    ("commandes", 19, 12, 6, 1),    # 6 règles qualité ; ORD0000000002 livrée deux fois
    ("logs_web", 8, 6, 2, 0),       # ligne illisible, 32 janvier ; pas de déduplication des logs
])
def test_silver_lignes_propres_rejets_doublons(lac, table, lues, propres, rejets, doublons):
    ligne = audit(lac, "silver")[table]
    assert (ligne["lignes_lues"], ligne["lignes_ecrites"],
            ligne["lignes_rejetees"], ligne["lignes_doublons"]) == (lues, propres, rejets, doublons)
    assert lues == propres + rejets + doublons


def test_chaque_regle_qualite_des_commandes_a_rejete_sa_ligne(lac):
    motifs = {r["order_id"].split(";")[0]: r["motif_rejet"] for r in lac["lire"]("rejets", "commandes").collect()}
    assert motifs["ORD0000000008"] == "quantite_invalide"
    assert motifs["ORD0000000009"] == "product_id_invalide"
    assert motifs["ORD0000000010"] == "order_ts_hors_periode"
    assert motifs["ORD0000000011"].startswith("ligne_malformee")
    assert motifs["ORD0000000017"] == "pays_inconnu"
    assert motifs["ORD0000000018"] == "canal_inconnu"


def test_doublon_garde_le_statut_le_plus_avance(lac):
    commandes = lac["lire"]("silver", "commandes")
    assert commandes.filter("order_id = 'ORD0000000002'").select("status").collect()[0][0] == "COMPLETED"


def test_normalisations_des_commandes(lac):
    c = {r["order_id"]: r for r in lac["lire"]("silver", "commandes").collect()}
    assert c["ORD0000000004"]["unit_price_eur"] == Decimal("89.00")   # « 89,00 »
    assert c["ORD0000000005"]["country"] == "FR"                      # « France »
    assert c["ORD0000000006"]["country"] == "DE"                      # pays vide, entrepôt WH-DE-01
    assert c["ORD0000000013"]["fk_client_ok"] is False                # client inconnu : signalé, gardé
    assert c["ORD0000000016"]["flag_quantite_atypique"] is True       # 250 > 200


def test_clients_pseudonymises(lac):
    clients = lac["lire"]("silver", "clients")
    assert "email" not in clients.columns
    ruiz = clients.filter("customer_id = 'C0000003'").first()
    assert ruiz["email_domaine"] == "ruiz.example" and len(ruiz["email_hash"]) == 64


def test_gold_une_ligne_de_fait_par_commande(lac):
    ligne = audit(lac, "gold")["fait_ventes"]
    assert ligne["lignes_lues"] == ligne["lignes_ecrites"] == 12


def test_gold_prix_catalogue_en_vigueur_a_la_date_de_commande(lac):
    """SCD type 2 : P00002 passe de 120 à 121 EUR le 15/01/2026."""
    fait = {r["order_id"]: r["prix_catalogue_eur"] for r in lac["lire"]("gold", "fait_ventes").collect()}
    assert fait["ORD0000000002"] == Decimal("120.00")                 # commande du 03/01
    assert fait["ORD0000000012"] == Decimal("121.00")                 # commande du 15/01


def test_l_audit_identifie_l_execution_et_son_journal(lac):
    for job in ("bronze", "silver", "gold"):
        lignes = list(audit(lac, job).values())
        assert len({r["app_id"] for r in lignes}) == 1 and lignes[0]["app_id"]
        assert {r["environnement"] for r in lignes} == {"local"}
        journal = Path(lignes[0]["journal"])
        assert journal.parent == lac["racine"] / "logs" and journal.name.startswith(f"{job}_")
        assert f"fin du job {job}" in journal.read_text(encoding="utf-8")


def test_rejouer_le_bronze_ne_cree_pas_de_doublon(spark, lac):
    executer(spark, lac["conf"], "bronze", "J1", lambda s, c, su: bronze.lancer(s, c, "J1", su))
    assert lac["lire"]("bronze", "commandes").filter("ingest_date = 'J1'").count() == 19
    executions = lac["lire"]("audit").filter("job = 'bronze' AND etape = 'commandes'")
    assert executions.select("app_id").count() == 2                    # deux lignes d'audit, une par exécution


def test_exemple_inventaire_de_la_livraison(spark, lac):
    """src/exemple.py : fichiers, lignes et octets de chaque source, comparés aux fichiers eux-mêmes."""
    suivi = executer(spark, lac["conf"], "exemple", "J1", lambda s, c, su: exemple.lancer(s, c, su, "J1"))
    assert suivi.echecs == []
    lu = {r["source"]: (r["fichiers"], r["lignes"], r["octets"])
          for r in lac["lire"]("exemples", "inventaire_livraisons").filter(F.col("jour") == "J1").collect()}
    attendu = {}
    for source in exemple.SOURCES:
        fichiers = sorted((LIVRAISON / source).iterdir())
        attendu[source] = (len(fichiers), sum(len(f.read_bytes().splitlines()) for f in fichiers),
                           sum(f.stat().st_size for f in fichiers))
    assert lu == attendu
    assert lu["commandes"][0] == 2                            # livraison en deux fichiers part-*


def test_exemple_source_absente_tracee_sans_bloquer(spark, lac, tmp_path):
    """Une livraison inexistante : chaque source en ERREUR dans l'audit, rien d'écrit, job en échec."""
    conf = copy.deepcopy(lac["conf"])
    conf["stockage"] = normaliser_stockage(tmp_path)
    suivi = executer(spark, conf, "exemple", "J9", lambda s, c, su: exemple.lancer(s, c, su, "J9"))
    statuts = {r["etape"]: r["statut"] for r in spark.read.parquet(chemin(conf, "audit")).collect()}
    assert statuts == {**{s: "ERREUR" for s in exemple.SOURCES}, "ecriture": "ECART"}
    assert sorted(suivi.echecs) == sorted([*exemple.SOURCES, "ecriture"])


# Tables écrites par le streaming (vérifiées dans tests/test_streaming.py) et par la comparaison du lot 6
TABLES_HORS_BATCH = {"/silver/capteurs", "/rejects/capteurs", "/gold/capteurs_alertes", "/gold/capteurs_fenetres"}


def test_dictionnaire_decrit_chaque_table_produite(spark, lac):
    """docs/DICTIONNAIRE_DONNEES.md : chaque colonne de chaque table produite, avec son type exact."""
    produites = D.schemas_du_lac(spark, lac["racine"], ["bronze", "silver", "rejects", "gold", "audit"])
    assert len(produites) == 29                     # 4 bronze, 4 silver, 7 rejets, 13 gold, 1 audit
    assert D.ecarts(produites, D.tables_documentees()) == []


def test_dictionnaire_sans_table_disparue(spark, lac):
    """Une table décrite dans le dictionnaire existe encore (hors flux et lot 6, produits ailleurs)."""
    produites = set(D.schemas_du_lac(spark, lac["racine"], ["bronze", "silver", "rejects", "gold", "audit"]))
    documentees = {t for t in D.tables_documentees() if not t.startswith("/gold/lot6")}
    assert documentees - TABLES_HORS_BATCH == produites
