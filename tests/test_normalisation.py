from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from src.common import normalisation as N


def valeur(spark, fonction, brut, horaire=False):
    """Applique une fonction de normalisation à une seule valeur."""
    col = fonction("x")
    if horaire:
        # On compare le texte affiché à l'heure de la session (Paris), pas l'objet Python
        col = F.date_format(col, "yyyy-MM-dd HH:mm:ss")
    return spark.createDataFrame([(brut,)], "x string").select(col.alias("r")).first()["r"]


@pytest.mark.parametrize("brut, attendu", [
    ("FR", "FR"), (" fr ", "FR"), ("France", "FR"), ("FRA", "FR"),
    ("Deutschland", "DE"), ("España", "ES"), ("USA", "US"), ("United Kingdom", "GB"),
    ("Atlantide", None), ("", None), (None, None),
])
def test_pays(spark, brut, attendu):
    assert valeur(spark, N.pays, brut) == attendu


@pytest.mark.parametrize("brut, attendu", [
    ("2026-01-13T14:16:49", "2026-01-13 14:16:49"),
    (" 2026-01-13T14:16:49 ", "2026-01-13 14:16:49"),
    ("2026-01-13 14:16:49", "2026-01-13 14:16:49"),
    ("13/01/2026 14:16:49", "2026-01-13 14:16:49"),
    ("1768310209000", "2026-01-13 14:16:49"),      # epoch ms, affiché à l'heure de Paris
    ("N/A", None), ("hier", None), ("", None), (None, None),
])
def test_horodatage(spark, brut, attendu):
    assert valeur(spark, N.horodatage, brut, horaire=True) == attendu


@pytest.mark.parametrize("brut, attendu", [
    ("43.62", Decimal("43.62")), ("205,16", Decimal("205.16")), ("-21.04", Decimal("-21.04")),
    ("abc", None), ("", None),
])
def test_montant(spark, brut, attendu):
    assert valeur(spark, N.montant, brut) == attendu


@pytest.mark.parametrize("brut, attendu", [
    ("2021-03-09", date(2021, 3, 9)), ("09/03/2021", date(2021, 3, 9)), ("hier", None),
])
def test_date(spark, brut, attendu):
    assert valeur(spark, N.date, brut) == attendu


@pytest.mark.parametrize("brut, attendu", [("  abc  ", "abc"), ("   ", None), (None, None)])
def test_texte(spark, brut, attendu):
    assert valeur(spark, N.texte, brut) == attendu