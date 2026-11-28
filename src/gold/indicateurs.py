"""Indicateurs métier de la couche gold."""
from pyspark.sql import Window, functions as F


def ventes_valides(fait):
    """Règle métier : le chiffre d'affaires exclut les commandes annulées."""
    return fait.filter(~F.col("est_annulee"))


# 1. CA, commandes et panier moyen par jour et par pays
def ca_jour_pays(fait):
    return (ventes_valides(fait)
            .groupBy("order_date", "code_pays")
            .agg(F.sum("montant_ligne").alias("ca_eur"),
                 F.count("*").alias("nb_commandes"),
                 F.sum("quantity").alias("quantite"))
            .withColumn("panier_moyen_eur", F.round(F.col("ca_eur") / F.col("nb_commandes"), 2)))


# 2. Top N des produits par CA dans chaque pays (fonction de fenêtre)
def top_produits_par_pays(fait, dim_produit, n):
    ca = (ventes_valides(fait)
          .groupBy("code_pays", "product_id")
          .agg(F.sum("montant_ligne").alias("ca_eur"), F.sum("quantity").alias("quantite")))
    # row_number avec product_id en second critère : classement stable en cas d'égalité
    w = Window.partitionBy("code_pays").orderBy(F.desc("ca_eur"), F.asc("product_id"))
    noms = dim_produit.filter("is_current AND product_sk != -1").select("product_id", "product_name", "family")
    return (ca.withColumn("rang", F.row_number().over(w))
              .filter(F.col("rang") <= n)
              .join(F.broadcast(noms), "product_id", "left")
              .select("code_pays", "rang", "product_id", "product_name", "family", "ca_eur", "quantite"))


# 3. CA quotidien et moyenne mobile sur N jours
def ca_moyenne_mobile(fait, dim_date, fenetre):
    ca = ventes_valides(fait).groupBy("order_date").agg(F.sum("montant_ligne").alias("ca_eur"))
    # Tous les jours de la période, même sans vente (sinon la fenêtre « 7 lignes » ne vaut pas « 7 jours »)
    bornes = fait.agg(F.min("order_date").alias("d0"), F.max("order_date").alias("d1"))
    jours = (dim_date.join(bornes, (F.col("date") >= F.col("d0")) & (F.col("date") <= F.col("d1")))
             .select(F.col("date").alias("order_date")))
    # Fenêtre sans partition : Spark ramène tout sur une partition. Acceptable ici
    # (une ligne par jour), à éviter sur un grand volume.
    w = Window.orderBy("order_date").rowsBetween(-(fenetre - 1), 0)
    return (jours.join(ca, "order_date", "left")
            .withColumn("ca_eur", F.coalesce(F.col("ca_eur"), F.lit(0)))
            .withColumn("nb_jours", F.count("*").over(w))
            # Moyenne affichée seulement quand la fenêtre est complète
            .withColumn("ca_moyenne_mobile_eur",
                        F.when(F.col("nb_jours") == fenetre, F.round(F.avg("ca_eur").over(w), 2)))
            .drop("nb_jours")
            .orderBy("order_date"))


# 4. Écart entre prix facturé et prix catalogue applicable (SCD2), par famille
def remise_par_famille(fait, dim_produit):
    familles = dim_produit.select("product_sk", "family")
    return (ventes_valides(fait)
            .filter(F.col("prix_catalogue_eur").isNotNull())
            .join(F.broadcast(familles), "product_sk")
            .groupBy("family")
            .agg(F.sum("montant_catalogue").alias("ca_catalogue_eur"),
                 F.sum("montant_ligne").alias("ca_facture_eur"),
                 F.count("*").alias("nb_lignes"),
                 F.sum((F.col("prix_facture_eur") < F.col("prix_catalogue_eur")).cast("int")).alias("nb_lignes_remisees"),
                 F.sum((F.col("prix_facture_eur") > F.col("prix_catalogue_eur")).cast("int")).alias("nb_lignes_au_dessus_catalogue"))
            .withColumn("remise_pct",
                        F.round((1 - F.col("ca_facture_eur") / F.col("ca_catalogue_eur")) * 100, 2)))


# 5. Taux d'annulation et de retour par canal
def annulation_par_canal(fait):
    return (fait.groupBy("channel")
            .agg(F.count("*").alias("nb_commandes"),
                 F.round(100 * F.avg(F.col("est_annulee").cast("double")), 2).alias("taux_annulation_pct"),
                 F.round(100 * F.avg((F.col("status") == "RETURNED").cast("double")), 2).alias("taux_retour_pct")))


# 6. CA par segment client
def ca_par_segment(fait, dim_client):
    segments = dim_client.select("customer_id", "segment")
    return (ventes_valides(fait)
            .join(F.broadcast(segments), "customer_id", "left")
            .withColumn("segment", F.coalesce(F.col("segment"), F.lit("Client inconnu")))
            .groupBy("segment")
            .agg(F.sum("montant_ligne").alias("ca_eur"),
                 F.count("*").alias("nb_commandes"),
                 F.countDistinct("customer_id").alias("nb_clients")))


# 7. Taux d'erreurs 404 et 500 par jour (logs web)
def erreurs_web_jour(logs):
    def nb(condition):
        return F.sum(condition.cast("int"))
    return (logs.groupBy("log_date")
            .agg(F.count("*").alias("nb_requetes"),
                 nb(F.col("statut") == 404).alias("nb_404"),
                 nb(F.col("statut") == 500).alias("nb_500"),
                 nb(F.col("statut") >= 500).alias("nb_5xx"),
                 F.round(F.avg("temps_reponse_ms"), 1).alias("temps_moyen_ms"))
            .withColumn("taux_404_pct", F.round(100 * F.col("nb_404") / F.col("nb_requetes"), 2))
            .withColumn("taux_500_pct", F.round(100 * F.col("nb_500") / F.col("nb_requetes"), 2)))


# 8. Détection d'incident, heure par heure
def incidents_web(logs, k_sigma, min_erreurs):
    heures = (logs.withColumn("heure", F.date_trunc("hour", "ts"))
              .groupBy("heure")
              .agg(F.count("*").alias("nb_requetes"),
                   F.sum((F.col("statut") >= 500).cast("int")).alias("nb_5xx"),
                   F.avg("temps_reponse_ms").alias("temps_moyen_ms"))
              .withColumn("taux_5xx", F.col("nb_5xx") / F.col("nb_requetes")))
    stats = heures.agg(F.avg("taux_5xx").alias("mu_t"), F.stddev("taux_5xx").alias("sd_t"),
                       F.avg("temps_moyen_ms").alias("mu_ms"), F.stddev("temps_moyen_ms").alias("sd_ms"))
    z_taux = (F.col("taux_5xx") - F.col("mu_t")) / F.col("sd_t")
    z_temps = (F.col("temps_moyen_ms") - F.col("mu_ms")) / F.col("sd_ms")
    return (heures.crossJoin(stats)                      # stats = 1 ligne
            .withColumn("z_taux_5xx", F.round(z_taux, 2))
            .withColumn("z_temps", F.round(z_temps, 2))
            .withColumn("est_incident",
                        (z_taux > k_sigma) & (z_temps > k_sigma) & (F.col("nb_5xx") >= min_erreurs))
            .withColumn("temps_moyen_ms", F.round("temps_moyen_ms", 1))
            .withColumn("taux_5xx_pct", F.round(100 * F.col("taux_5xx"), 2))
            .select("heure", "nb_requetes", "nb_5xx", "taux_5xx_pct", "temps_moyen_ms",
                    "z_taux_5xx", "z_temps", "est_incident")
            .orderBy("heure"))