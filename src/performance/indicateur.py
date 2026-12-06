"""L'indicateur mesuré au lot 7 : top N produits par pays en chiffre d'affaires, avec le prix catalogue
applicable à la date de commande (SCD type 2).

C'est l'indicateur n°2 du gold (`top_produits_par_pays`) précédé de la jointure de `fait_ventes`.
La logique métier est la même quelle que soit la stratégie : seule la façon de joindre change,
donc tous les scénarios doivent rendre exactement le même résultat (vérifié par le benchmark).
"""
from datetime import date, timedelta

from pyspark.sql import Window, functions as F

STRATEGIES = ("smj", "broadcast", "salage")


def mois_de_la_periode(debut, fin):
    """('2026-01', '2026-03') pour la période [2026-01-01, 2026-04-01[."""
    dernier = date.fromisoformat(fin) - timedelta(days=1)
    return debut[:7], dernier.isoformat()[:7]


def colonne_sel(cles_chaudes, facteur):
    """Sous-clé de salage de la commande : 0 pour une clé ordinaire, 0..facteur-1 pour une clé chaude.

    Calculée sur des colonnes que l'indicateur lit de toute façon (date, quantité, prix, pays) : saler sur
    order_id répartirait mieux encore, mais obligerait à lire cette colonne, la plus lourde du fichier
    (mesuré : +80 % d'octets lus). Déterministe : le même résultat à chaque calcul, même si une tâche est relancée."""
    chaude = F.col("product_id").isin(list(cles_chaudes))
    graine = F.xxhash64("order_date", "quantity", "unit_price_eur", "country")
    return F.when(chaude, F.pmod(graine, F.lit(facteur))).otherwise(F.lit(0))


def _en_vigueur():
    """Version du produit en vigueur à la date de commande : valid_from <= date < valid_to."""
    fin_des_temps = F.lit("9999-12-31").cast("date")
    return ((F.col("product_id") == F.col("v_product_id"))
            & (F.col("valid_from") <= F.col("order_date"))
            & (F.col("order_date") < F.coalesce(F.col("valid_to"), fin_des_temps)))


def joindre_versions(commandes, versions, strategie, cles_chaudes=(), facteur=8):
    """Rattache chaque commande à la version de produit en vigueur.

    smj       : jointure sort-merge, les deux côtés sont redistribués par product_id. La clé
                chaude se retrouve entière dans une seule partition : c'est le skew.
    broadcast : la petite table (quelques centaines de versions) est envoyée à chaque exécuteur,
                les commandes ne bougent pas : plus de shuffle, donc plus de skew.
    salage    : la table de versions est dupliquée `facteur` fois pour les clés chaudes, et chaque
                commande chaude reçoit une sous-clé : la clé chaude est répartie sur `facteur` partitions.
    """
    if strategie not in STRATEGIES:
        raise ValueError(f"stratégie inconnue : {strategie} (attendu : {STRATEGIES})")
    v = versions.select(F.col("product_id").alias("v_product_id"), "family",
                        "prix_catalogue_eur", "valid_from", "valid_to")
    if strategie == "broadcast":
        return commandes.join(F.broadcast(v), _en_vigueur(), "left")
    if strategie == "smj":
        return commandes.join(v, _en_vigueur(), "left")
    copies = F.when(F.col("v_product_id").isin(list(cles_chaudes)),
                    F.sequence(F.lit(0), F.lit(facteur - 1))).otherwise(F.array(F.lit(0)))
    v_sale = v.withColumn("v_sel", F.explode(copies))
    c_sale = commandes.withColumn("sel", colonne_sel(cles_chaudes, facteur))
    return c_sale.join(v_sale, _en_vigueur() & (F.col("sel") == F.col("v_sel")), "left").drop("sel", "v_sel")


def periode_filtree(commandes, debut, fin):
    """Commandes de la période [debut, fin[, hors annulées : les lignes qui entrent dans la jointure."""
    premier, dernier = mois_de_la_periode(debut, fin)
    return commandes.filter(
        (F.col("order_date") >= F.lit(debut).cast("date")) & (F.col("order_date") < F.lit(fin).cast("date"))
        # Redondant avec les dates, mais seul ce filtre permet d'écarter des dossiers `annee_mois=...`
        & (F.col("annee_mois") >= premier) & (F.col("annee_mois") <= dernier)
        & (F.col("status") != "CANCELLED"))


def base_enrichie(commandes, versions, debut, fin, strategie="smj", cles_chaudes=(), facteur=8):
    """Commandes de la période avec famille et prix catalogue de la version applicable."""
    return joindre_versions(periode_filtree(commandes, debut, fin), versions, strategie, cles_chaudes, facteur)


def top_produits_par_pays(base, n):
    ca = (base.groupBy("country", "product_id")
          .agg(F.sum(F.col("quantity") * F.col("unit_price_eur")).alias("ca_eur"),
               F.sum(F.col("quantity") * F.col("prix_catalogue_eur")).alias("ca_catalogue_eur"),
               F.sum("quantity").alias("quantite")))
    # product_id en second critère : classement stable en cas d'égalité
    w = Window.partitionBy("country").orderBy(F.desc("ca_eur"), F.asc("product_id"))
    return (ca.withColumn("rang", F.row_number().over(w))
            .filter(F.col("rang") <= n)
            .orderBy("country", "rang"))


def ca_par_famille(base):
    """2e sortie sur la même base (sert à justifier le cache : la base est lue par plusieurs calculs)."""
    return (base.groupBy("family")
            .agg(F.sum(F.col("quantity") * F.col("unit_price_eur")).alias("ca_eur"), F.count("*").alias("lignes"))
            .orderBy("family"))


def ca_par_mois(base):
    """3e sortie sur la même base."""
    return (base.groupBy("annee_mois")
            .agg(F.sum(F.col("quantity") * F.col("unit_price_eur")).alias("ca_eur"), F.count("*").alias("lignes"))
            .orderBy("annee_mois"))
