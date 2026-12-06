from datetime import date
from decimal import Decimal as D

import pytest
from pyspark.sql import functions as F

from src.performance import diagnostic, jeu, rapport, scenarios, stockage
from src.performance import indicateur as I
from src.performance.mesure import plan, resumer

P = {"graine": 7, "lignes": 3000, "partitions_generation": 2, "mois": 12, "produits": 60,
     "produit_chaud": {"id": "P00042", "part": 0.30}, "zipf": 2.0, "fichiers_csv": 2,
     "top_n": 3, "periode": {"debut": "2026-01-01", "fin": "2026-04-01"},
     "salage": {"plafond": 16}, "seuil_cle_chaude": 10,
     "aqe_skew": {"seuil_octets": "8MB", "taille_cible": "4MB"},
     "optimise": {"compression": "snappy", "shuffle_partitions": 16}}
SCHEMA_CMD = ("order_id string, order_date date, product_id string, quantity int, "
              "unit_price_eur decimal(12,2), country string, status string, annee_mois string")
SCHEMA_VERSIONS = jeu.SCHEMA_VERSIONS


@pytest.fixture(scope="module")
def commandes(spark):
    return jeu.commandes_synthetiques(spark, P).cache()


@pytest.fixture(scope="module")
def versions(spark):
    return jeu.versions_produits(spark, P).cache()


def cmd(spark, *lignes):
    """lignes = (order_id, jour, produit, quantité, prix, pays, statut)"""
    return spark.createDataFrame(
        [(o, j, p, q, D(prix), pays, st, j.strftime("%Y-%m")) for o, j, p, q, prix, pays, st in lignes], SCHEMA_CMD)


def top(df_base, n=3):
    return [tuple(r) for r in I.top_produits_par_pays(df_base, n).collect()]


# ---------- Jeu de mesure ----------

def test_jeu_taille_colonnes_et_bornes(commandes):
    assert commandes.columns == jeu.COLONNES
    assert commandes.count() == 3000
    assert commandes.select("order_id").distinct().count() == 3000
    bornes = commandes.agg(F.min("order_date"), F.max("order_date"), F.min("quantity"), F.min("unit_price_eur")).first()
    assert bornes[0] >= date(2026, 1, 1) and bornes[1] <= date(2026, 12, 31)
    assert bornes[2] >= 1 and bornes[3] > 0
    assert {r[0] for r in commandes.select("status").distinct().collect()} <= {"COMPLETED", "SHIPPED", "CANCELLED", "RETURNED"}


def test_jeu_reproductible_quel_que_soit_le_nombre_de_partitions(spark, commandes):
    """Même graine : mêmes lignes, même si on change le découpage en partitions."""
    autre = jeu.commandes_synthetiques(spark, {**P, "partitions_generation": 5})
    empreinte = lambda df: df.agg(F.sum(F.xxhash64(*df.columns))).first()[0]
    assert empreinte(autre) == empreinte(commandes)
    sans_graine = jeu.commandes_synthetiques(spark, {**P, "graine": 8})
    assert empreinte(sans_graine) != empreinte(commandes)


def test_jeu_produit_chaud_domine(commandes):
    compteurs = diagnostic.compteurs_par_cle(commandes)
    part = compteurs["P00042"] / 3000
    assert 0.28 < part < 0.45
    assert max(compteurs, key=compteurs.get) == "P00042"


def test_versions_couvrent_chaque_date_une_seule_fois(commandes, versions):
    """Pas de trou ni de chevauchement : chaque commande reçoit exactement un prix catalogue."""
    for strategie in ("smj", "broadcast"):
        j = I.joindre_versions(commandes, versions, strategie)
        assert j.count() == 3000
        assert j.filter(F.col("prix_catalogue_eur").isNull()).count() == 0


# ---------- Indicateur : règles métier ----------

@pytest.fixture
def deux_versions(spark):
    """P1 : 10 € jusqu'au 31/01 inclus, 12 € à partir du 01/02."""
    return spark.createDataFrame([
        ("P1", "P1", "Fam", D("10.00"), date(2025, 1, 1), date(2026, 2, 1), 1),
        ("P1", "P1", "Fam", D("12.00"), date(2026, 2, 1), None, 2),
    ], SCHEMA_VERSIONS)


@pytest.mark.parametrize("strategie", ["smj", "broadcast", "salage"])
def test_prix_catalogue_a_la_date_de_commande(spark, deux_versions, strategie):
    c = cmd(spark, ("A", date(2026, 1, 31), "P1", 1, "9.00", "FR", "COMPLETED"),
            ("B", date(2026, 2, 1), "P1", 1, "9.00", "FR", "COMPLETED"))
    base = I.joindre_versions(c, deux_versions, strategie, cles_chaudes=["P1"], facteur=4)
    prix = {r["order_id"]: r["prix_catalogue_eur"] for r in base.select("order_id", "prix_catalogue_eur").collect()}
    assert prix == {"A": D("10.00"), "B": D("12.00")}     # valid_from inclus, valid_to exclu


@pytest.mark.parametrize("strategie", ["smj", "broadcast", "salage"])
def test_top_n_exclut_annulees_et_hors_periode(spark, deux_versions, strategie):
    c = cmd(spark,
            ("1", date(2026, 1, 10), "P1", 2, "10.00", "FR", "COMPLETED"),     # 20 € retenus
            ("2", date(2026, 1, 11), "P1", 1, "10.00", "FR", "SHIPPED"),       # 10 € retenus
            ("3", date(2026, 1, 12), "P1", 5, "10.00", "FR", "CANCELLED"),     # annulée : ignorée
            ("4", date(2026, 4, 1), "P1", 5, "10.00", "FR", "COMPLETED"),      # fin de période exclue
            ("5", date(2025, 12, 31), "P1", 5, "10.00", "FR", "COMPLETED"))    # avant la période
    base = I.base_enrichie(c, deux_versions, "2026-01-01", "2026-04-01", strategie, ["P1"], 4)
    assert top(base) == [("FR", "P1", D("30.00"), D("30.00"), 3, 1)]


@pytest.mark.parametrize("strategie", ["smj", "broadcast", "salage"])
def test_top_n_garde_n_produits_par_pays_avec_departage_stable(spark, deux_versions, strategie):
    versions = deux_versions.unionAll(spark.createDataFrame(
        [(f"P{i}", f"P{i}", "Fam", D("1.00"), date(2025, 1, 1), None, 1) for i in range(2, 6)], SCHEMA_VERSIONS))
    # Même CA pour P2..P5 : le plus petit product_id gagne
    lignes = [(f"o{i}", date(2026, 2, 1), f"P{i}", 1, "5.00", "DE", "COMPLETED") for i in range(2, 6)]
    base = I.base_enrichie(cmd(spark, *lignes), versions, "2026-01-01", "2026-04-01", strategie, [], 4)
    assert [(r[0], r[1], r[5]) for r in top(base, 2)] == [("DE", "P2", 1), ("DE", "P3", 2)]


def test_strategie_inconnue(spark, deux_versions):
    with pytest.raises(ValueError, match="stratégie inconnue"):
        I.joindre_versions(cmd(spark), deux_versions, "magique")


def test_periode_mois():
    assert I.mois_de_la_periode("2026-01-01", "2026-04-01") == ("2026-01", "2026-03")   # fin exclue
    assert I.mois_de_la_periode("2026-01-01", "2026-01-15") == ("2026-01", "2026-01")


def test_strategies_donnent_le_meme_resultat(commandes, versions):
    """Le cœur du benchmark : seule la façon de joindre change, jamais le résultat."""
    chaudes = diagnostic.cles_chaudes(diagnostic.compteurs_par_cle(commandes), 10)
    assert "P00042" in chaudes
    resultats = {s: top(I.base_enrichie(commandes, versions, "2026-01-01", "2026-04-01", s, chaudes, 4))
                 for s in I.STRATEGIES}
    assert resultats["smj"] == resultats["broadcast"] == resultats["salage"]
    assert len(resultats["smj"]) > 5


# ---------- Skew ----------

def test_ratio_et_cles_chaudes():
    assert diagnostic.ratio_max_mediane([1, 1, 1, 10]) == 10
    assert diagnostic.ratio_max_mediane([5, 5, 5]) == 1
    assert diagnostic.cles_chaudes({"a": 100, "b": 10, "c": 10, "d": 10}, 5) == ["a"]
    assert diagnostic.cles_chaudes({"a": 10, "b": 10, "c": 12}, 5) == []


def test_facteur_salage():
    assert diagnostic.facteur_salage(9000, 300, 64) == 30        # une sous-clé pèse une partition médiane
    assert diagnostic.facteur_salage(900000, 300, 64) == 64      # plafonné
    assert diagnostic.facteur_salage(100, 300, 64) == 2          # jamais moins de 2 sous-clés
    assert diagnostic.facteur_salage(100, 0, 64) == 64           # partition médiane vide : pas de division par zéro


def test_colonne_sel(spark):
    df = spark.range(400).select(
        F.when(F.col("id") % 2 == 0, "P00042").otherwise("P00001").alias("product_id"),
        F.expr("date_add(date'2026-01-01', cast(id % 90 as int))").alias("order_date"),
        (F.col("id") % 7 + 1).cast("int").alias("quantity"),
        F.round(F.col("id") % 13 + 0.5, 2).cast("decimal(12,2)").alias("unit_price_eur"),
        F.lit("FR").alias("country"))
    sel = df.select("product_id", I.colonne_sel(["P00042"], 4).alias("sel"))
    assert {r["sel"] for r in sel.filter("product_id = 'P00001'").collect()} == {0}       # clé ordinaire : jamais salée
    assert {r["sel"] for r in sel.filter("product_id = 'P00042'").collect()} == {0, 1, 2, 3}
    assert sel.collect() == df.select("product_id", I.colonne_sel(["P00042"], 4).alias("sel")).collect()   # déterministe


def test_le_salage_ne_lit_aucune_colonne_en_plus(spark, jeu_ecrit):
    """Saler sur order_id obligerait à lire cette colonne : le salage doit se contenter des colonnes déjà lues."""
    lues = lambda df: next(l for l in plan(df).splitlines() if l.startswith("ReadSchema"))
    base = I.base_enrichie(stockage.lire(spark, jeu_ecrit, "parquet_snappy"), jeu.versions_produits(spark, P),
                           "2026-01-01", "2026-04-01", "salage", ["P00042"], 4)
    assert "order_id" not in lues(I.top_produits_par_pays(base, 3))


def test_diagnostic_et_salage_reequilibrent(commandes):
    d = diagnostic.diagnostiquer(commandes, 8, 10, 16)
    assert d["cle_max"] == "P00042" and "P00042" in d["cles_chaudes"]
    assert d["ratio_par_cle"] > 10
    assert 2 <= d["facteur_salage"] <= 16
    # Salée, la plus grosse partition perd au moins le quart de ses lignes (sur 8 partitions seulement,
    # des collisions de hachage entre sous-clés limitent le gain ; à 200 partitions le gain est bien plus net)
    assert d["plus_grosse_partition_apres_salage"] < 0.75 * d["plus_grosse_partition_avant"]
    assert d["ratio_partitions_apres_salage"] < d["ratio_partitions_avant"]


# ---------- Stockage ----------

DISPOSITIONS = ["csv_infer", "csv_schema", "parquet_snappy", "parquet_none", "parquet_gzip", "parquet_zstd",
                "orc_snappy", "parquet_mois_naif", "parquet_mois_compact"]


@pytest.fixture(scope="module")
def jeu_ecrit(spark, commandes, tmp_path_factory):
    racine = "file://" + str(tmp_path_factory.mktemp("bench"))
    for nom in stockage.ecritures("zstd"):
        stockage.ecrire(commandes, racine, nom, P)
    return racine


@pytest.mark.parametrize("nom", DISPOSITIONS + ["parquet_mois_compact_zstd"])
def test_chaque_disposition_relit_les_memes_donnees(spark, commandes, jeu_ecrit, nom):
    relu = stockage.lire(spark, jeu_ecrit, nom)
    assert relu.count() == 3000
    assert relu.dtypes == stockage.typer(commandes).dtypes
    somme = lambda df: df.agg(F.sum(F.col("quantity") * F.col("unit_price_eur"))).first()[0]
    assert somme(relu) == somme(commandes)


def test_partitionnement_par_mois_compact_ecrit_moins_de_fichiers(spark, jeu_ecrit):
    def fichiers(nom):
        return len(stockage.lire(spark, jeu_ecrit, nom).inputFiles())
    assert fichiers("parquet_mois_compact") == 12                       # un fichier par mois
    assert fichiers("parquet_mois_naif") > fichiers("parquet_mois_compact")
    assert fichiers("csv_schema") == P["fichiers_csv"]


def filtres_de_partition(df):
    """Ligne PartitionFilters du plan (absente quand la table n'a aucune colonne de partition)."""
    return next((l for l in plan(df).splitlines() if "PartitionFilters" in l), "")


def test_le_filtre_de_periode_elague_les_dossiers_par_mois(spark, jeu_ecrit):
    """Sans le filtre sur annee_mois, Spark lirait les 12 mois : c'est ce qui rend le partitionnement utile."""
    partitionne = I.periode_filtree(stockage.lire(spark, jeu_ecrit, "parquet_mois_compact"), "2026-01-01", "2026-04-01")
    assert "annee_mois" in filtres_de_partition(partitionne)
    plat = I.periode_filtree(stockage.lire(spark, jeu_ecrit, "parquet_snappy"), "2026-01-01", "2026-04-01")
    assert "annee_mois" not in filtres_de_partition(plat)           # pas de dossiers par mois : tout est lu


# ---------- Reprise de données existantes ----------

def test_depuis_silver_multiplie_sans_changer_la_repartition(spark):
    silver = spark.createDataFrame([
        ("O1", None, date(2026, 1, 5), "C1", "P00042", 2, D("10.00"), "FR", "web", "COMPLETED"),
        ("O2", None, date(2026, 2, 5), "C2", "P00042", 1, D("10.00"), "DE", "edi", "SHIPPED"),
        ("O3", None, date(2026, 2, 6), "C3", "P00001", 1, D("20.00"), "FR", "web", "COMPLETED"),
    ], "order_id string, order_ts timestamp, order_date date, customer_id string, product_id string, "
       "quantity int, unit_price_eur decimal(12,2), country string, channel string, status string")
    x4 = jeu.depuis_silver(silver, 4)
    assert x4.columns == jeu.COLONNES and x4.count() == 12
    assert x4.select("order_id").distinct().count() == 12                       # order_id reste unique
    assert diagnostic.compteurs_par_cle(x4) == {"P00042": 8, "P00001": 4}       # même répartition, x4
    assert {r[0] for r in x4.select("annee_mois").distinct().collect()} == {"2026-01", "2026-02"}


def test_versions_depuis_gold_retire_le_produit_inconnu(spark):
    dim = spark.createDataFrame([(5, "P1", "Nom", "Fam", "Cat", D("1.00"), date(2025, 1, 1), None, True, 1),
                                 (-1, "INCONNU", "Produit inconnu", "Inconnue", "Inconnue", None, None, None, True, 0)],
                                "product_sk long, product_id string, product_name string, family string, category string, "
                                "prix_catalogue_eur decimal(12,2), valid_from date, valid_to date, is_current boolean, version int")
    assert [r["product_id"] for r in jeu.versions_depuis_gold(dim).collect()] == ["P1"]


# ---------- Scénarios, mesure et rapport ----------

def test_scenarios_coherents():
    for compression in ("snappy", "zstd"):
        p = {**P, "optimise": {"compression": compression, "shuffle_partitions": 8, "aqe": True}}
        liste = scenarios.liste(p)
        noms = [s.nom for s in liste]
        assert len(noms) == len(set(noms))
        ecrites = set(stockage.DOSSIERS) | set(stockage.ecritures(compression))
        assert all(s.disposition in ecrites for s in liste)
        assert all(s.strategie in I.STRATEGIES and 1 <= s.sorties <= 3 for s in liste)
        assert liste[0].nom == "naif"                                        # le naïf passe en premier : c'est la référence
        assert ("cumul_compression" in noms) == (compression != "snappy")
        assert ("retrait_compression" in noms) == (compression != "snappy")
        optimise = next(s for s in liste if s.nom == "optimise")
        assert optimise.disposition == stockage.nom_mois_compact(compression)
        assert optimise.sql["spark.sql.adaptive.enabled"] == "true"
        assert optimise.sql["spark.sql.shuffle.partitions"] == "8"


def test_chaque_retrait_ne_defait_qu_un_seul_reglage_de_la_version_optimisee():
    p = {**P, "optimise": {"compression": "zstd", "shuffle_partitions": 8, "aqe": True}}
    liste = {s.nom: s for s in scenarios.liste(p)}
    opt = liste["optimise"]
    assert opt.strategie == "broadcast" and opt.disposition == "parquet_mois_compact_zstd"
    assert liste["retrait_format"].disposition == "csv_schema" and liste["retrait_format"].sql == opt.sql
    assert liste["retrait_partitionnement"].disposition == "parquet_zstd"
    assert liste["retrait_compression"].disposition == "parquet_mois_compact"
    assert liste["retrait_broadcast"].strategie == "smj" and liste["retrait_broadcast"].sql == opt.sql
    assert "spark.sql.shuffle.partitions" not in liste["retrait_shuffle"].sql               # retour aux 200 par défaut
    assert liste["retrait_shuffle"].sql["spark.sql.adaptive.enabled"] == "true"             # AQE reste actif
    assert "spark.sql.adaptive.enabled" not in liste["retrait_aqe"].sql
    assert all(liste[nom].serie == "retrait" for nom in liste if nom.startswith("retrait_"))


def test_cache_compare_une_base_bon_marche_et_une_base_couteuse():
    liste = {s.nom: s for s in scenarios.liste(P)}
    for etiquette, disposition in (("", "parquet_snappy"), ("csv_", "csv_schema")):
        assert liste[f"cache_{etiquette}non_3_sorties"].disposition == disposition
        assert not liste[f"cache_{etiquette}non_3_sorties"].cache and liste[f"cache_{etiquette}oui_3_sorties"].cache
        assert liste[f"cache_{etiquette}oui_3_sorties"].sorties == 3 and liste[f"cache_{etiquette}oui_1_sortie"].sorties == 1
    assert liste["skew_aqe_force"].sql["spark.sql.adaptive.forceOptimizeSkewedJoin"] == "true"
    assert scenarios.BASE["spark.sql.adaptive.forceOptimizeSkewedJoin"] == "false"          # rien ne fuit d'un scénario à l'autre


def test_resumer():
    assert resumer([3.0, 1.0, 2.0]) == {"mediane_s": 2.0, "min_s": 1.0, "max_s": 3.0}


def mesure(duree, **autres):
    return {"duree_s": duree, "identique": True, **autres}


def scenario(serie, levier, duree, **kw):
    return {"serie": serie, "levier": levier, "description": "d", "disposition": "parquet_snappy",
            "runs": [mesure(duree, entree_mo=10.0, tache_max_s=0.8, tache_mediane_s=0.01)],
            "mediane_s": duree, "min_s": duree, "max_s": duree, **kw}


def test_rapport_gain_contre_la_reference_du_levier():
    res = {"meta": {"source": "synthetique", "lignes": 4000000}, "jeu": {}, "diagnostic": {}, "lecture": {},
           "scenarios": {"naif": scenario("seul", "reference", 100.0), "format_parquet": scenario("seul", "format", 50.0),
                         "skew_broadcast": scenario("seul", "skew", 30.0), "skew_salage": scenario("seul", "skew", 45.0)}}
    texte = rapport.generer(res)
    assert "−50 % (x2,0)" in texte                      # format_parquet contre le naïf
    assert "−40 % (x1,7)" in texte                      # skew_broadcast contre format_parquet, pas contre le naïf
    assert "+0 %" not in texte and "0,80 / 0,01" in texte
    assert rapport.gain(None, 10) == "-"


def test_rapport_retraits_classes_par_impact():
    res = {"meta": {}, "jeu": {}, "diagnostic": {}, "lecture": {},
           "scenarios": {"optimise": scenario("cumul", "cumul", 2.0),
                         "retrait_format": scenario("retrait", "format", 16.0),
                         "retrait_broadcast": scenario("retrait", "skew", 3.0),
                         "retrait_aqe": scenario("retrait", "aqe", 2.2)}}
    lignes = rapport.partie_retraits(res).splitlines()
    assert "Version optimisée : 2,0 s" in lignes[0]
    corps = [l for l in lignes if l.startswith("| ") and "`retrait_" in l]
    assert [l.split("|")[3].strip() for l in corps] == ["`retrait_format`", "`retrait_broadcast`", "`retrait_aqe`"]
    assert "x8,0" in corps[0] and "x1,5" in corps[1]    # 16 s / 2 s ; 3 s / 2 s


def test_rapport_cache_associe_chaque_scenario_a_sa_version_sans_cache():
    res = {"meta": {}, "jeu": {}, "diagnostic": {}, "lecture": {},
           "scenarios": {"cache_csv_non_3_sorties": scenario("cache", "cache", 40.0),
                         "cache_csv_oui_3_sorties": scenario("cache", "cache", 20.0)}}
    texte = rapport.partie_cache(res)
    assert "−50 % (x2,0)" in texte                      # le cache CSV fait gagner la moitié du temps


def test_rapport_tableau_shuffle_ne_melange_pas_les_series():
    """Le tableau des partitions de shuffle compare des réglages sur la même base : la version « optimisée sans
    shuffle » (autre jointure, autre stockage) n'y a pas sa place, sinon elle apparaîtrait comme « plus rapide »."""
    res = {"meta": {}, "jeu": {}, "diagnostic": {}, "lecture": {},
           "scenarios": {"shuffle_16": scenario("seul", "shuffle", 3.0), "shuffle_200": scenario("seul", "shuffle", 5.0),
                         "retrait_shuffle": scenario("retrait", "shuffle", 1.8)}}
    lignes = [l for l in rapport.partie_shuffle(res).splitlines() if l.startswith("| d")]
    assert len(lignes) == 2                      # shuffle_16 et shuffle_200, pas retrait_shuffle
    assert "plus rapide" in lignes[0] and "plus rapide" not in lignes[1]


def test_rapport_pas_de_parcours_pour_une_mesure_partielle():
    """Une mesure partielle (--seulement) n'a qu'une étape du parcours : pas de tableau d'une ligne."""
    res = {"meta": {}, "jeu": {}, "diagnostic": {}, "lecture": {},
           "scenarios": {"format_parquet": scenario("seul", "format", 4.0)}}
    assert rapport.partie_cumul(res) == ""
    res["scenarios"]["naif"] = scenario("seul", "reference", 30.0)
    assert "`naif`" in rapport.partie_cumul(res) and "`format_parquet`" in rapport.partie_cumul(res)
