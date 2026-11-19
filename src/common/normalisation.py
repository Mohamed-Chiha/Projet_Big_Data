"""Fonctions de normalisation communes (fonctions natives Spark uniquement, pas d'UDF).

Chaque fonction prend un nom de colonne et renvoie une expression Spark.
"""
from pyspark.sql import functions as F

# Toutes les écritures rencontrées dans les données (après passage en majuscules)
PAYS = {
    "FR": "FR", "FRA": "FR", "FRANCE": "FR",
    "DE": "DE", "DEU": "DE", "DEUTSCHLAND": "DE", "GERMANY": "DE", "ALLEMAGNE": "DE",
    "ES": "ES", "ESP": "ES", "ESPAÑA": "ES", "SPAIN": "ES", "ESPAGNE": "ES",
    "IT": "IT", "ITA": "IT", "ITALIA": "IT", "ITALY": "IT", "ITALIE": "IT",
    "GB": "GB", "GBR": "GB", "UK": "GB", "UNITED KINGDOM": "GB", "ROYAUME-UNI": "GB",
    "US": "US", "USA": "US", "UNITED STATES": "US", "ÉTATS-UNIS": "US",
    "PL": "PL", "POL": "PL", "POLSKA": "PL", "POLAND": "PL", "POLOGNE": "PL",
    "CN": "CN", "CHN": "CN", "CHINA": "CN", "CHINE": "CN",
    "BE": "BE", "BEL": "BE", "BELGIQUE": "BE", "BELGIUM": "BE",
    "NL": "NL", "NLD": "NL", "NEDERLAND": "NL", "NETHERLANDS": "NL", "PAYS-BAS": "NL",
}


def carte(dictionnaire):
    """Transforme un dict Python en map Spark : carte(D)[colonne] donne la valeur associée."""
    return F.create_map(*[F.lit(x) for paire in dictionnaire.items() for x in paire])


def texte(nom):
    """Supprime les espaces autour ; une chaîne vide devient null."""
    c = F.trim(F.col(nom))
    return F.when(c == "", None).otherwise(c)


def pays(nom):
    """« fr », « France », « FRA » -> « FR ». Valeur inconnue ou vide -> null."""
    return carte(PAYS)[F.upper(F.trim(F.col(nom)))]


def horodatage(nom):
    """Accepte les 4 formats rencontrés, sinon null. Interprété à l'heure de Paris."""
    c = F.trim(F.col(nom))
    return F.coalesce(
        F.to_timestamp(c, "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(c, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(c, "dd/MM/yyyy HH:mm:ss"),
        # Epoch en millisecondes (13 chiffres) : un instant absolu, affiché ensuite à l'heure de Paris
        F.when(c.rlike(r"^\d{13}$"), F.timestamp_millis(c.cast("long"))),
    )


def date(nom):
    """Date au format ISO ou français ; sinon null."""
    c = F.trim(F.col(nom))
    return F.coalesce(F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "dd/MM/yyyy"))


def montant(nom):
    """« 205,16 » -> 205.16. Type décimal : pas d'erreur d'arrondi sur des euros."""
    return F.regexp_replace(F.trim(F.col(nom)), ",", ".").cast("decimal(12,2)")