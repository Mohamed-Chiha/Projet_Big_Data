import json
import os
from argparse import Namespace

import pytest
from pyspark.sql import functions as F

from src.streaming import capteurs as C
from src.streaming.run_streaming import demarrer, ecrire_par_lot
from tests import dictionnaire as D

SEUILS = {"temperature": 85, "vibration": 12, "pression": 8}


def evt(event_id, metric, value, heure, machine="FR-LIM-01-M01"):
    return json.dumps({"event_id": event_id, "sensor_id": f"S-{machine}-X", "machine_id": machine,
                       "site": machine[:9], "country": machine[:2], "metric": metric,
                       "value": value, "unit": "-", "event_time": f"2026-01-31T{heure}+01:00"})


@pytest.fixture(scope="module")
def flux(spark, tmp_path_factory):
    """Quatre fichiers déposés l'un après l'autre, traités un par micro-lot."""
    tmp_path = tmp_path_factory.mktemp("flux")
    landing = tmp_path / "landing" / "capteurs"
    landing.mkdir(parents=True)
    fichiers = {
        "capteurs_20260131T080005.jsonl": [
            evt("E1", "temperature", 50.0, "08:00:01.000"),
            evt("E2", "vibration", 13.5, "08:00:02.000"),
            evt("E2", "vibration", 13.5, "08:00:02.000"),
            '{"event_id":"E9","sensor_id":"S-FR',
            evt("E3", "pression", "7.5", "08:00:03.000"),
            evt("E4", "temperature", -999.0, "08:00:04.000"),
            evt("E5", "temperature", None, "08:00:04.500"),
        ],
        "capteurs_20260131T081005.jsonl": [
            evt("E6", "temperature", 90.0, "08:10:01.000"),
            evt("E2", "vibration", 13.5, "08:00:02.000"),
        ],
        "capteurs_20260131T081010.jsonl": [
            evt("E8", "vibration", 3.0, "08:10:05.000"),
        ],
        # 9 min de retard. Spark écarte un événement par rapport au watermark du lot
        # précédent : il faut un lot de plus après E6 pour que E7 soit ignoré.
        "capteurs_20260131T081015.jsonl": [
            evt("E7", "temperature", 60.0, "08:01:00.000"),
        ],
    }
    for i, (nom, lignes) in enumerate(fichiers.items()):
        f = landing / nom
        f.write_text("\n".join(lignes) + "\n", encoding="utf-8")
        os.utime(f, (1_000_000 + i * 10, 1_000_000 + i * 10))   # ordre de dépôt

    conf = {"stockage": "file://" + str(tmp_path),
            "chemins": {"landing": "/landing", "checkpoints": "/checkpoints", "silver": "/silver",
                        "gold": "/gold", "rejets": "/rejects"},
            "streaming": {"watermark": "6 minutes", "fenetre": "1 minute",
                          "declencheur": "1 second", "seuils": SEUILS}}
    for q in demarrer(spark, conf, Namespace(une_fois=True, fichiers_par_lot=1)):
        q.awaitTermination()
    return lambda zone: spark.read.parquet(f"file://{tmp_path}/{zone}")


def ids(df):
    return sorted(r["event_id"] for r in df.select("event_id").collect())


def test_rejets_avec_motif(flux):
    rejets = flux("rejects/capteurs")
    motifs = sorted(r["motif_rejet"] for r in rejets.collect())
    assert motifs == ["ligne_malformee|event_id_manquant|event_time_invalide|machine_manquante"
                      "|metrique_inconnue|valeur_absente", "valeur_absente", "valeur_absente"]


def test_doublons_et_retard(flux):
    # E2 reçu trois fois, dont une dans un autre fichier ; E7 arrive après le watermark
    assert ids(flux("silver/capteurs")) == ["E1", "E2", "E3", "E6", "E8"]


def test_valeur_en_texte_gardee(flux):
    e3 = flux("silver/capteurs").filter("event_id = 'E3'").first()
    assert e3["value"] == 7.5


def test_alertes_sur_seuil(flux):
    assert ids(flux("gold/capteurs_alertes")) == ["E2", "E6"]


def test_fenetres_fermees_seulement(flux):
    fen = flux("gold/capteurs_fenetres")
    lignes = sorted((r["d"], r["metric"], r["nb_mesures"], r["nb_depassements"])
                    for r in fen.select(F.date_format("debut", "HH:mm").alias("d"), "metric",
                                        "nb_mesures", "nb_depassements").collect())
    # La minute de 08:10 n'est pas encore fermée par le watermark : pas écrite
    assert lignes == [("08:00", "pression", 1, 0), ("08:00", "temperature", 1, 0),
                      ("08:00", "vibration", 1, 1)]


def test_reprise_du_meme_lot_sans_doublon(spark, tmp_path):
    sortie = "file://" + str(tmp_path / "sortie")
    lot = spark.createDataFrame([("E1", 1.0), ("E2", 2.0)], "event_id string, value double")
    ecrire = ecrire_par_lot((sortie, None))
    ecrire(lot, 7)
    ecrire(lot, 7)          # même batch_id rejoué après un arrêt
    ecrire(lot.limit(1), 8)
    assert spark.read.parquet(sortie).count() == 3


def test_normaliser_valeurs(spark, df_texte):
    df = df_texte(["event_id", "sensor_id", "machine_id", "site", "country", "metric", "value",
                   "unit", "event_time", "_corrupt_record", "fichier"],
                  [("E1", "S", "M", "S", "FR", " Temperature ", "58,14", "C",
                    "2026-01-31T08:00:02.110+01:00", None, "/x/capteurs_20260131T080005.jsonl")])
    r = C.normaliser(df).first()
    assert (r["metric"], r["value"], round(r["retard_s"], 2)) == ("temperature", 58.14, 2.89)


def test_dictionnaire_decrit_les_tables_du_flux(flux):
    """docs/DICTIONNAIRE_DONNEES.md : colonnes et types des quatre tables écrites par le streaming."""
    tables = ["/silver/capteurs", "/rejects/capteurs", "/gold/capteurs_alertes", "/gold/capteurs_fenetres"]
    produites = {t: D.schema(flux(t.lstrip("/"))) for t in tables}
    assert D.ecarts(produites, D.tables_documentees()) == []
