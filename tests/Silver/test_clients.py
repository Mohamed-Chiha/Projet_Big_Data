from datetime import date

import pytest

from src.common.qualite import appliquer_regles, separer
from src.silver.clients import dedupliquer, normaliser, pseudonymiser, regles

COLS = ["customer_id", "company_name", "contact_first_name", "contact_last_name", "email",
        "phone", "country", "city", "segment", "created_at", "updated_at",
        "_corrupt_record", "ingest_date", "source_file", "ingest_ts"]


def client(**kw):
    base = dict(customer_id="C0000044", company_name="Construct Fontaine GmbH",
                contact_first_name="Sofiane", contact_last_name="Zhang",
                email="sofiane.zhang30@constructfontaineg.de", phone="+49 878 845 8310",
                country="DE", city="München", segment="Intégrateur", created_at="2024-12-30",
                updated_at="2024-12-30T03:31:10", _corrupt_record=None, ingest_date="J1",
                source_file="f", ingest_ts=None)
    base.update(kw)
    return tuple(base[c] for c in COLS)


def traiter(df_texte, *lignes, sel="sel-de-test"):
    valides, rejets = separer(appliquer_regles(normaliser(df_texte(COLS, list(lignes))), regles()))
    propres, doublons = dedupliquer(valides)
    return pseudonymiser(propres, sel), rejets, doublons


def test_doublon_a_la_casse_et_aux_espaces_pres(df_texte):
    propres, _, doublons = traiter(df_texte, client(),
                                   client(company_name="  Construct Fontaine GmbH ",
                                          email="SOFIANE.ZHANG30@CONSTRUCTFONTAINEG.DE"))
    assert propres.count() == 1 and doublons.count() == 1


def test_la_derniere_mise_a_jour_gagne(df_texte):
    propres, _, _ = traiter(df_texte, client(),
                            client(city="Berlin", updated_at="2026-02-10T09:00:00", ingest_date="J2"))
    assert propres.first()["city"] == "Berlin"


def test_donnees_personnelles_supprimees(df_texte):
    propres, _, _ = traiter(df_texte, client())
    assert not {"contact_first_name", "contact_last_name", "phone", "email"} & set(propres.columns)
    assert propres.first()["email_domaine"] == "constructfontaineg.de"


def test_pseudonyme_stable_et_dependant_du_sel(df_texte):
    h1 = traiter(df_texte, client())[0].first()["email_hash"]
    h2 = traiter(df_texte, client(email=" SOFIANE.ZHANG30@constructfontaineg.de"))[0].first()["email_hash"]
    h3 = traiter(df_texte, client(), sel="un-autre-sel")[0].first()["email_hash"]
    assert h1 == h2            # même personne -> même pseudonyme
    assert h1 != h3            # sans le bon sel, impossible de recalculer le pseudonyme
    assert len(h1) == 64


def test_email_invalide_signale_sans_rejeter_le_client(df_texte):
    propres, rejets, _ = traiter(df_texte, client(email="eva.jones59_at_automationlisas.fr"))
    r = propres.first()
    assert rejets.count() == 0 and r["email_valide"] is False and r["email_hash"] is None


def test_formats_et_valeurs_manquantes(df_texte):
    r = traiter(df_texte, client(created_at="30/12/2024", segment="", country="Deutschland"))[0].first()
    assert r["created_at"] == date(2024, 12, 30)
    assert r["segment"] == "Non renseigné"
    assert r["country"] == "DE"


def test_identifiant_invalide_rejete(df_texte):
    _, rejets, _ = traiter(df_texte, client(customer_id="X12"))
    assert rejets.first()["motifs_rejet"] == ["customer_id_invalide"]


def test_sel_absent_refuse(df_texte):
    with pytest.raises(ValueError):
        traiter(df_texte, client(), sel="")