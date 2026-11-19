"""Dimensions du modèle en étoile (couche gold)."""
from pyspark.sql import functions as F

PAYS = {
    "FR": ("France", "UE"), "DE": ("Allemagne", "UE"), "ES": ("Espagne", "UE"),
    "IT": ("Italie", "UE"), "BE": ("Belgique", "UE"), "NL": ("Pays-Bas", "UE"),
    "PL": ("Pologne", "UE"), "GB": ("Royaume-Uni", "Hors UE"),
    "US": ("États-Unis", "Hors UE"), "CN": ("Chine", "Hors UE"),
}
JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]

SCHEMA_PRODUIT = ("product_sk long, product_id string, product_name string, family string, "
                  "category string, prix_catalogue_eur decimal(12,2), valid_from date, "
                  "valid_to date, is_current boolean, version int")


def dim_date(spark, debut, fin):
    """Un jour par ligne entre debut et fin inclus."""
    jours = spark.range(1).select(
        F.explode(F.sequence(F.to_date(F.lit(debut)), F.to_date(F.lit(fin)))).alias("date"))
    jour_iso = (F.dayofweek("date") + 5) % 7 + 1          # 1 = lundi … 7 = dimanche
    return jours.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("annee"),
        F.quarter("date").alias("trimestre"),
        F.month("date").alias("mois"),
        F.date_format("date", "yyyy-MM").alias("annee_mois"),
        F.weekofyear("date").alias("semaine_iso"),
        F.dayofmonth("date").alias("jour"),
        jour_iso.alias("jour_semaine"),
        F.element_at(F.array(*[F.lit(j) for j in JOURS]), jour_iso).alias("nom_jour"),
        (jour_iso >= 6).alias("est_weekend"),
    )


def dim_produit(spark, produits):
    """Une ligne par version de produit (SCD2), plus le membre « Produit inconnu » (-1)."""
    versions = produits.select(
        "product_sk", "product_id", "product_name", "family", "category",
        F.col("unit_price_eur").alias("prix_catalogue_eur"),
        "valid_from", "valid_to", "is_current", "version")
    inconnu = spark.createDataFrame(
        [(-1, "INCONNU", "Produit inconnu", "Inconnue", "Inconnue", None, None, None, True, 0)],
        SCHEMA_PRODUIT)
    return versions.unionByName(inconnu)


def dim_client(clients):
    return clients.select("customer_id", "company_name", "segment",
                          F.col("country").alias("code_pays"), "city",
                          "email_domaine", "email_valide", "created_at")


def dim_pays(spark):
    return spark.createDataFrame([(code, nom, zone) for code, (nom, zone) in PAYS.items()],
                                 "code_pays string, nom_pays string, zone string")