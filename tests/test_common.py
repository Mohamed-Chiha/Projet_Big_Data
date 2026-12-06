"""Socle commun du lot 8 : configuration local/cluster, session Spark, journal, table d'audit."""
import copy
import logging
import re
from datetime import datetime, timezone
from pathlib import Path

import pytest

from src.common import audit as A
from src.common.config import (charger_config, chemin, environnements, fusionner,
                               normaliser_stockage)
from src.common.journal import FormatJournal, creer_journal, fichier_journal
from src.common.spark import options_session

RACINE_PROJET = Path(__file__).resolve().parents[1]
CONFIG = RACINE_PROJET / "config"


@pytest.fixture(autouse=True)
def sans_variables(monkeypatch):
    """Les variables du poste ou de la CI ne doivent pas influencer ces tests."""
    for v in ("PIPELINE_ENV", "PIPELINE_STOCKAGE", "PIPELINE_CONFIG_DIR"):
        monkeypatch.delenv(v, raising=False)


# --- Configuration ---------------------------------------------------------------------------

def test_cluster_par_defaut():
    conf = charger_config(dossier=CONFIG)
    assert conf["environnement"] == "cluster"
    assert conf["spark"]["master"] == "yarn"
    assert chemin(conf, "silver", "produits") == "hdfs://namenode:8020/silver/produits"


def test_local_stockage_relatif_devient_uri_absolue(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)                            # chemin relatif = relatif au dossier de lancement
    conf = charger_config("local", dossier=CONFIG)
    assert conf["stockage"] == (tmp_path / "data").resolve().as_uri()
    assert chemin(conf, "raw", "J1/commandes").startswith("file:///")
    assert chemin(conf, "raw", "J1/commandes").endswith("/data/raw/J1/commandes")


def test_environnement_choisi_par_variable(monkeypatch):
    monkeypatch.setenv("PIPELINE_ENV", "local")
    assert charger_config(dossier=CONFIG)["spark"]["master"].startswith("local")


def test_argument_prioritaire_sur_la_variable(monkeypatch):
    monkeypatch.setenv("PIPELINE_ENV", "local")
    assert charger_config("cluster", dossier=CONFIG)["environnement"] == "cluster"


def test_environnement_inconnu_message_clair():
    with pytest.raises(ValueError, match=r"recette.*\['cluster', 'local'\]"):
        charger_config("recette", dossier=CONFIG)


def test_environnements_disponibles():
    assert environnements(CONFIG) == ["cluster", "local"]


def test_stockage_remplace_par_variable(monkeypatch):
    monkeypatch.setenv("PIPELINE_STOCKAGE", "hdfs://namenode:8020/demo_lot8/")
    conf = charger_config("cluster", dossier=CONFIG)
    assert chemin(conf, "bronze", "commandes") == "hdfs://namenode:8020/demo_lot8/bronze/commandes"


def test_parametres_communs_presents_dans_chaque_environnement():
    local, cluster = (charger_config(e, dossier=CONFIG) for e in ("local", "cluster"))
    for cle in ("chemins", "livraisons", "gold", "streaming", "fuseau"):
        assert local[cle] == cluster[cle]
    assert local["stockage"] != cluster["stockage"]


def test_fusion_recursive_sans_modifier_les_entrees():
    base = {"spark": {"master": "yarn", "shuffle_partitions": 16}, "gold": {"top_n": 5}}
    ajout = {"spark": {"master": "local[*]"}, "journal": {"dossier": "logs"}}
    copie = copy.deepcopy(base)
    assert fusionner(base, ajout) == {"spark": {"master": "local[*]", "shuffle_partitions": 16},
                                      "gold": {"top_n": 5}, "journal": {"dossier": "logs"}}
    assert base == copie


def test_une_liste_remplace_au_lieu_de_fusionner():
    assert fusionner({"a": [1, 2]}, {"a": [3]}) == {"a": [3]}


@pytest.mark.parametrize("brut, attendu", [
    ("hdfs://namenode:8020", "hdfs://namenode:8020"),
    ("hdfs://namenode:8020/", "hdfs://namenode:8020"),
    ("file:///tmp/lac", "file:///tmp/lac"),
])
def test_normaliser_stockage_garde_les_uri(brut, attendu):
    assert normaliser_stockage(brut) == attendu


def test_zone_inconnue():
    with pytest.raises(KeyError, match="Zone inconnue « platine »"):
        chemin(charger_config("local", dossier=CONFIG), "platine")


def test_configuration_incomplete(tmp_path):
    (tmp_path / "pipeline.yaml").write_text("chemins: {raw: /raw}\n", encoding="utf-8")
    (tmp_path / "local.yaml").write_text("environnement: local\nstockage: data\n", encoding="utf-8")
    with pytest.raises(ValueError, match=r"clés absentes : \['spark', 'journal'\]"):
        charger_config("local", dossier=tmp_path)


def test_dossier_de_configuration_introuvable(monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_CONFIG_DIR", str(tmp_path / "absent"))
    with pytest.raises(FileNotFoundError, match="pipeline.yaml introuvable"):
        charger_config("local")


def test_fichier_yaml_qui_n_est_pas_un_dictionnaire(tmp_path):
    (tmp_path / "pipeline.yaml").write_text("- une\n- liste\n", encoding="utf-8")
    (tmp_path / "local.yaml").write_text("environnement: local\n", encoding="utf-8")
    with pytest.raises(ValueError, match="dictionnaire YAML"):
        charger_config("local", dossier=tmp_path)


# --- Session Spark ---------------------------------------------------------------------------

def test_options_session_selon_l_environnement():
    cluster = options_session(charger_config("cluster", dossier=CONFIG))
    local = options_session(charger_config("local", dossier=CONFIG))
    assert cluster["spark.sql.shuffle.partitions"] == "16"     # valeur justifiée par le lot 7
    assert local["spark.sql.shuffle.partitions"] == "4"
    assert local["spark.eventLog.enabled"] == "false" and "spark.eventLog.enabled" not in cluster
    for o in (cluster, local):
        assert o["spark.sql.session.timeZone"] == "Europe/Paris"
        assert o["spark.sql.sources.partitionOverwriteMode"] == "dynamic"


def test_la_session_des_tests_vient_du_code_commun(spark):
    assert spark.sparkContext.master == "local[2]"
    assert spark.conf.get("spark.sql.session.timeZone") == "Europe/Paris"


# --- Journal ---------------------------------------------------------------------------------

def conf_journal(dossier):
    return {"fuseau": "Europe/Paris", "journal": {"dossier": str(dossier), "niveau": "INFO"}}


def test_journal_a_l_ecran_et_dans_un_fichier(tmp_path, capsys):
    journal = creer_journal("silver", conf_journal(tmp_path), horodatage="20260115-120000")
    journal.info("commandes : %s lignes lues", 19)
    fichier = tmp_path / "silver_20260115-120000.log"
    assert fichier_journal() == str(fichier)
    ligne = fichier.read_text(encoding="utf-8").strip()
    assert re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d INFO    silver \| commandes : 19 lignes lues", ligne)
    assert "silver | commandes : 19 lignes lues" in capsys.readouterr().out


def test_modules_ecrivent_dans_le_journal_du_job(tmp_path):
    creer_journal("bronze", conf_journal(tmp_path), horodatage="t")
    logging.getLogger("pipeline.bronze").warning("schéma : nouvelles colonnes ['promo_code']")
    assert "WARNING bronze | schéma" in (tmp_path / "bronze_t.log").read_text(encoding="utf-8")


def test_niveau_du_journal(tmp_path):
    conf = conf_journal(tmp_path)
    conf["journal"]["niveau"] = "WARNING"
    journal = creer_journal("gold", conf, horodatage="t")
    journal.info("invisible")
    journal.warning("visible")
    assert (tmp_path / "gold_t.log").read_text(encoding="utf-8").count("|") == 1


def test_deux_appels_pas_de_message_en_double(tmp_path):
    creer_journal("bronze", conf_journal(tmp_path), horodatage="a")
    journal = creer_journal("silver", conf_journal(tmp_path), horodatage="b")
    journal.info("une seule fois")
    assert len(logging.getLogger("pipeline").handlers) == 2          # écran + fichier
    assert "une seule fois" not in (tmp_path / "bronze_a.log").read_text(encoding="utf-8")


@pytest.mark.parametrize("instant_utc, heure_paris", [
    (datetime(2026, 1, 15, 12, 0, tzinfo=timezone.utc), "2026-01-15 13:00:00"),   # hiver : UTC+1
    (datetime(2026, 7, 15, 12, 0, tzinfo=timezone.utc), "2026-07-15 14:00:00"),   # été : UTC+2
])
def test_journal_a_l_heure_de_paris_meme_sur_une_machine_en_utc(instant_utc, heure_paris):
    record = logging.LogRecord("pipeline.gold", logging.INFO, __file__, 1, "x", None, None)
    record.created = instant_utc.timestamp()
    assert FormatJournal("Europe/Paris").formatTime(record) == heure_paris


def test_dossier_de_journal_impossible_le_job_continue(tmp_path, capsys):
    bloque = tmp_path / "fichier"
    bloque.write_text("", encoding="utf-8")                # un fichier à la place du dossier
    journal = creer_journal("silver", conf_journal(bloque))
    journal.info("le traitement continue")
    sortie = capsys.readouterr().out
    assert "fichier de journal impossible" in sortie and "le traitement continue" in sortie
    assert fichier_journal() is None


# --- Table d'audit ---------------------------------------------------------------------------

@pytest.fixture
def conf_audit(conf_locale, tmp_path):
    conf = copy.deepcopy(conf_locale)
    conf["stockage"] = normaliser_stockage(tmp_path / "lac")
    return conf


def lire_audit(spark, conf):
    return {r["etape"]: r for r in spark.read.parquet(chemin(conf, "audit")).collect()}


def test_une_ligne_par_etape_avec_comptes_statut_et_duree(spark, conf_audit):
    with A.Suivi(spark, conf_audit, "silver", "J1") as suivi:
        with suivi.etape("commandes") as e:
            e.compter(lues=19, ecrites=12, rejetees=6, doublons=1)
        with suivi.etape("logs_web") as e:
            e.compter(lues=8, ecrites=5, rejetees=2, doublons=0)
            e.ecart("lignes lues différentes de propres + rejets + doublons")
    lignes = lire_audit(spark, conf_audit)
    c, w = lignes["commandes"], lignes["logs_web"]
    assert (c["job"], c["jour"], c["statut"], c["environnement"]) == ("silver", "J1", "OK", "local")
    assert (c["lignes_lues"], c["lignes_ecrites"], c["lignes_rejetees"], c["lignes_doublons"]) == (19, 12, 6, 1)
    assert c["duree_s"] >= 0 and c["fin"] >= c["debut"]
    assert c["app_id"] == spark.sparkContext.applicationId
    assert w["statut"] == "ECART" and "propres" in w["message"]
    assert suivi.echecs == ["logs_web"]
    assert sorted(spark.read.parquet(chemin(conf_audit, "audit")).columns) == sorted(A.COLONNES)


def test_etape_non_bloquante_le_job_passe_a_la_suivante(spark, conf_audit):
    with A.Suivi(spark, conf_audit, "silver", "J1") as suivi:
        with suivi.etape("produits", bloquante=False):
            raise ValueError("bronze produits absent")
        with suivi.etape("clients") as e:
            e.compter(lues=8)
    lignes = lire_audit(spark, conf_audit)
    assert lignes["produits"]["statut"] == "ERREUR"
    assert lignes["produits"]["message"] == "ValueError: bronze produits absent"
    assert lignes["clients"]["statut"] == "OK"
    assert suivi.echecs == ["produits"]


def test_etape_bloquante_arrete_le_job_mais_l_audit_est_ecrit(spark, conf_audit):
    with pytest.raises(ZeroDivisionError):
        with A.Suivi(spark, conf_audit, "gold", "toutes") as suivi:
            with suivi.etape("dim_date"):
                1 / 0
            with suivi.etape("fait_ventes"):                 # jamais atteinte
                pass
    lignes = lire_audit(spark, conf_audit)
    assert list(lignes) == ["dim_date"] and lignes["dim_date"]["statut"] == "ERREUR"


def test_erreur_hors_etape_tracee(spark, conf_audit):
    with pytest.raises(KeyError):
        with A.Suivi(spark, conf_audit, "silver", "J4"):
            {}["J4"]                                         # ex. livraison absente de la configuration
    ligne = lire_audit(spark, conf_audit)[A.ETAPE_JOB]
    assert ligne["statut"] == "ERREUR" and ligne["message"].startswith("KeyError")


def test_interruption_notee_arret_et_pas_echec(spark, conf_audit):
    with pytest.raises(KeyboardInterrupt):
        with A.Suivi(spark, conf_audit, "streaming", "flux") as suivi:
            with suivi.etape("capteurs"):
                raise KeyboardInterrupt
    assert lire_audit(spark, conf_audit)["capteurs"]["statut"] == "ARRET"
    assert suivi.echecs == []


def test_un_seul_fichier_parquet_par_execution(spark, conf_audit):
    for _ in range(2):
        with A.Suivi(spark, conf_audit, "bronze", "J1") as suivi:
            for table in ("commandes", "produits", "clients", "logs_web"):
                with suivi.etape(table):
                    pass
    dossier = Path(chemin(conf_audit, "audit").removeprefix("file://"))
    assert len(list(dossier.glob("*.parquet"))) == 2
    assert spark.read.parquet(chemin(conf_audit, "audit")).count() == 8


def test_l_audit_reference_le_fichier_de_journal(spark, conf_audit, tmp_path):
    conf_audit["journal"]["dossier"] = str(tmp_path / "logs")
    journal = creer_journal("bronze", conf_audit, horodatage="t")
    with A.Suivi(spark, conf_audit, "bronze", "J1", journal) as suivi:
        with suivi.etape("clients") as e:
            e.compter(lues=8, ecrites=8)
    ligne = lire_audit(spark, conf_audit)["clients"]
    assert ligne["journal"] == str(tmp_path / "logs" / "bronze_t.log")
    texte = Path(ligne["journal"]).read_text(encoding="utf-8")
    assert "clients : OK en" in texte and "(lues 8, écrites 8)" in texte and "fin du job bronze" in texte


def test_etape_sans_comptes():
    e = A.Etape("dim_pays")
    e.compter(ecrites=10)
    assert (e.lues, e.ecrites, e.resume()) == (None, 10, "écrites 10")
