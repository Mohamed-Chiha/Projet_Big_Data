"""Table de faits des ventes : une ligne par commande, rattachée à la version du produit
en vigueur à la date de commande (SCD type 2)."""
from pyspark.sql import functions as F

def fin_des_temps():
    """Borne de fin des versions courantes (dans une fonction : une colonne Spark ne peut
    pas être créée au chargement du module, avant le démarrage de Spark)."""
    return F.lit("9999-12-31").cast("date")


def fait_ventes(commandes, dim_produit):
    # product_sk est un hash (xxhash64) : il peut être négatif. Seul -1 désigne l'inconnu.
    versions = (dim_produit.filter(F.col("product_sk") != -1)
                .select("product_sk", F.col("product_id").alias("version_product_id"),
                        "prix_catalogue_eur", "valid_from", "valid_to"))
    # Jointure sur le produit ET sur l'intervalle de validité de la version :
    # valid_from <= date de commande < valid_to (borne de fin exclue).
    # dim_produit est petite : broadcast, donc pas de shuffle sur la clé déséquilibrée P00042.
    en_vigueur = ((F.col("product_id") == F.col("version_product_id"))
                  & (F.col("valid_from") <= F.col("order_date"))
                  & (F.col("order_date") < F.coalesce(F.col("valid_to"), fin_des_temps())))
    f = commandes.join(F.broadcast(versions), en_vigueur, "left")
    return f.select(
        "order_id",
        F.date_format("order_date", "yyyyMMdd").cast("int").alias("date_key"),
        "order_date", "order_ts",
        F.coalesce(F.col("product_sk"), F.lit(-1).cast("long")).alias("product_sk"),
        "product_id", "customer_id",
        F.col("country").alias("code_pays"),
        "warehouse_id", "channel", "status",
        (F.col("status") == "CANCELLED").alias("est_annulee"),
        "quantity",
        F.col("unit_price_eur").alias("prix_facture_eur"),
        "prix_catalogue_eur",
        "montant_ligne",
        (F.col("quantity") * F.col("prix_catalogue_eur")).alias("montant_catalogue"),
        F.col("fk_client_ok").alias("client_connu"),
        "flag_quantite_atypique",
        F.date_format("order_date", "yyyy-MM").alias("annee_mois"),
    )