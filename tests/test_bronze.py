"""Le bronze ne doit perdre aucune ligne ni aucune information."""
import pytest
from pyspark.sql import functions as F

from src.bronze.ingestion import (COLONNE_CORROMPUE, controler_brut, lire_brut,
                                  lire_entete, schema_texte)

ENTETE = "order_id,order_ts,customer_id,product_id,quantity,unit_price_eur,country,warehouse_id,channel,status"
BONNE = "ORD0000000001,2026-01-13T14:16:49,C0000835,P00042,6,43.62,BE,WH-BE-01,web,SHIPPED"
CHAMPS_EN_TROP = "ORD0000005810,2026-01-21T06:34:25,C0003450,P00042,9,43.62,FR,WH-FR-01,web,COMPLETED,EXTRA,42"
POINT_VIRGULE = "ORD0000000772;2026-01-15T16:24:08;C0003136;P00291;1;66.78;GB;WH-GB-01;web;COMPLETED"
COUPEE = "ORD0000010781,2"


def lignes(*l):
    return "\n".join(l) + "\n"


def test_schema_explicite_tout_en_texte():
    schema = schema_texte(["a", "b"])
    assert schema.fieldNames() == ["a", "b", COLONNE_CORROMPUE]
    assert {f.dataType.simpleString() for f in schema.fields} == {"string"}


def test_lignes_malformees_conservees_et_signalees(spark, ecrire):
    chemin = ecrire("commandes", {"p1.csv": lignes(ENTETE, BONNE, CHAMPS_EN_TROP, POINT_VIRGULE, COUPEE)})
    rows = lire_brut(spark, chemin, "csv").collect()   # collect : toutes les colonnes sont lues

    assert len(rows) == 4                               # aucune ligne perdue
    corrompues = {r[COLONNE_CORROMPUE] for r in rows if r[COLONNE_CORROMPUE] is not None}
    # La ligne entière est gardée : les champs en trop (EXTRA,42) ne disparaissent plus
    assert corrompues == {CHAMPS_EN_TROP, POINT_VIRGULE, COUPEE}
    bonne = [r for r in rows if r[COLONNE_CORROMPUE] is None]
    assert len(bonne) == 1 and bonne[0]["status"] == "SHIPPED"


def test_entete_de_chaque_part_retire(spark, ecrire):
    chemin = ecrire("commandes", {"p1.csv": lignes(ENTETE, BONNE),
                                  "p2.csv": lignes(ENTETE, BONNE.replace("ORD0000000001", "ORD0000000002"))})
    df = lire_brut(spark, chemin, "csv")
    assert df.count() == 2
    assert df.filter(F.col("order_id") == "order_id").count() == 0


def test_evolution_de_schema_nouvelle_colonne_conservee(spark, ecrire):
    chemin = ecrire("commandes", {"p1.csv": lignes(ENTETE + ",currency", BONNE + ",EUR")})
    df = lire_brut(spark, chemin, "csv")
    assert "currency" in df.columns
    assert df.first()["currency"] == "EUR"


def test_entete_avec_bom(spark, ecrire):
    chemin = ecrire("commandes", {"p1.csv": "﻿" + lignes(ENTETE, BONNE)})
    assert lire_entete(spark, chemin)[0] == "order_id"


def test_controle_sans_perte_csv(spark, ecrire):
    chemin = ecrire("commandes", {"p1.csv": lignes(ENTETE, BONNE, "", CHAMPS_EN_TROP),
                                  "p2.csv": lignes(ENTETE, POINT_VIRGULE)})
    attendu = controler_brut(spark, chemin, "csv")
    assert attendu == {"attendues": 3, "vides": 1}
    assert lire_brut(spark, chemin, "csv").count() == attendu["attendues"]


def test_controle_detecte_des_entetes_differents(spark, ecrire):
    chemin = ecrire("commandes", {"p1.csv": lignes(ENTETE, BONNE),
                                  "p2.csv": lignes(ENTETE + ",currency", BONNE + ",EUR")})
    with pytest.raises(ValueError, match="En-têtes différents"):
        controler_brut(spark, chemin, "csv")


def test_logs_texte_toutes_les_lignes_gardees(spark, ecrire):
    log = '192.0.2.7 - - [01/Jan/2026:00:03:11 +0100] "GET / HTTP/1.1" 200 16777 "-" "Mozilla" 51'
    chemin = ecrire("logs_web", {"access.log": lignes(log, "", "192.0.2.7 - - [01/Jan/2026:")})
    attendu = controler_brut(spark, chemin, "text")
    assert attendu["attendues"] == 3
    assert lire_brut(spark, chemin, "text").count() == 3
