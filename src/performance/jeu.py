"""Jeu de mesure du lot 7 : commandes et versions de produits, avec un produit très fréquent.

Deux sources, même schéma (celui du silver, réduit aux colonnes utiles) :
- synthétique : généré à graine fixe, volume et déséquilibre réglables (config/pipeline.yaml) ;
- silver      : le vrai silver, multiplié N fois (order_id suffixé) pour atteindre un volume de livraison.
"""
from datetime import date
from decimal import Decimal

from pyspark.sql import functions as F

COLONNES = ["order_id", "order_ts", "order_date", "customer_id", "product_id", "quantity",
            "unit_price_eur", "country", "channel", "status", "annee_mois"]

# (valeur, part) : les parts somment à 1 ; la dernière valeur absorbe l'arrondi
PAYS = [("FR", .35), ("DE", .18), ("ES", .10), ("IT", .09), ("GB", .08),
        ("BE", .06), ("NL", .05), ("PL", .04), ("US", .03), ("CN", .02)]
STATUTS = [("COMPLETED", .70), ("SHIPPED", .23), ("CANCELLED", .05), ("RETURNED", .02)]
CANAUX = [("web", .50), ("edi", .20), ("commercial", .20), ("partenaire", .10)]
FAMILLES = ["Capteurs", "Moteurs", "Vannes", "Automates", "Câbles", "Fixations", "Outillage", "Maintenance"]

SCHEMA_VERSIONS = ("product_id string, product_name string, family string, "
                   "prix_catalogue_eur decimal(12,2), valid_from date, valid_to date, version int")


def fin_de_periode(mois, debut=date(2026, 1, 1)):
    """Premier jour du mois qui suit les `mois` mois couverts (borne exclue)."""
    total = debut.month - 1 + mois
    return date(debut.year + total // 12, total % 12 + 1, 1)


def _uniforme(nom, graine):
    """Nombre pseudo-aléatoire dans [0, 1) qui ne dépend que de l'id de la ligne (pas du nombre
    de partitions) : le même jeu est produit à chaque exécution."""
    return F.pmod(F.xxhash64(F.col("id"), F.lit(f"{graine}-{nom}")), F.lit(1_000_000)) / 1_000_000


def _choisir(u, table):
    """Valeur tirée selon des parts : choisir(u, [("a", .7), ("b", .3)])."""
    cumul, expr = 0.0, None
    for valeur, part in table[:-1]:
        cumul += part
        expr = F.when(u < cumul, F.lit(valeur)) if expr is None else expr.when(u < cumul, F.lit(valeur))
    return expr.otherwise(F.lit(table[-1][0]))


def commandes_synthetiques(spark, p, lignes=None):
    """`p` est la section `performance` de la configuration."""
    lignes = lignes or p["lignes"]
    graine, n_produits = p["graine"], p["produits"]
    u = lambda nom: _uniforme(nom, graine)
    debut, fin = date(2026, 1, 1), fin_de_periode(p["mois"])

    # Produit : une part fixe des commandes porte sur le produit chaud, le reste suit une
    # loi en puissance (u^zipf concentre les tirages sur les premiers numéros).
    rang_queue = F.floor(F.pow(u("produit"), F.lit(float(p["zipf"]))) * n_produits).cast("int") + 1
    numero_chaud = int(p["produit_chaud"]["id"][1:])
    numero = F.when(u("chaud") < p["produit_chaud"]["part"], F.lit(numero_chaud)).otherwise(rang_queue)

    # Horodatage : réparti uniformément sur la période
    secondes = (fin - debut).days * 86400
    ts = F.timestamp_seconds(F.unix_timestamp(F.lit(f"{debut} 00:00:00")) + (u("ts") * secondes).cast("long"))

    prix_base = 5 + F.pmod(numero * 7919, F.lit(995)) / 10.0
    return (spark.range(0, lignes, 1, p["partitions_generation"])
            .select(
                F.format_string("ORD%09d", F.col("id")).alias("order_id"),
                ts.alias("order_ts"),
                F.format_string("C%05d", (u("client") * 5000).cast("int") + 1).alias("customer_id"),
                F.format_string("P%05d", numero).alias("product_id"),
                (F.floor(F.pow(u("quantite"), F.lit(3.0)) * 30) + 1).cast("int").alias("quantity"),
                F.round(prix_base * (0.90 + 0.10 * u("remise")), 2).cast("decimal(12,2)").alias("unit_price_eur"),
                _choisir(u("pays"), PAYS).alias("country"),
                _choisir(u("canal"), CANAUX).alias("channel"),
                _choisir(u("statut"), STATUTS).alias("status"))
            .withColumn("order_date", F.to_date("order_ts"))
            .withColumn("annee_mois", F.date_format("order_date", "yyyy-MM"))
            .select(*COLONNES))


def versions_produits(spark, p):
    """Versions de prix (SCD type 2) : un produit sur trois change de prix en 2026, un sur neuf deux fois.
    Les versions d'un produit se suivent sans trou ni chevauchement ; la dernière est ouverte (valid_to nul)."""
    lignes = []
    for i in range(1, p["produits"] + 1):
        base = Decimal(str(round(5 + (i * 7919 % 995) / 10, 2)))
        coupures = []
        if i % 3 == 0:
            coupures.append(date(2026, 1 + i % 9, 15))
        if i % 9 == 0:
            coupures.append(date(2026, 10 + i % 3, 1))
        bornes = [date(2025, 1, 1)] + coupures + [None]
        for k in range(len(bornes) - 1):
            lignes.append((f"P{i:05d}", f"Produit {i}", FAMILLES[i % len(FAMILLES)],
                           (base * Decimal(100 + 5 * k) / 100).quantize(Decimal("0.01")),
                           bornes[k], bornes[k + 1], k + 1))
    return spark.createDataFrame(lignes, SCHEMA_VERSIONS)


def depuis_silver(commandes, facteur):
    """Commandes du silver multipliées par `facteur`. L'order_id est suffixé (il reste unique) ;
    la répartition des produits est conservée, donc le déséquilibre réel aussi."""
    copie = F.explode(F.sequence(F.lit(1), F.lit(facteur)))
    return (commandes.withColumn("copie", copie)
            .withColumn("order_id", F.concat_ws("-", "order_id", "copie"))
            .withColumn("annee_mois", F.date_format("order_date", "yyyy-MM"))
            .select(*COLONNES))


def versions_depuis_gold(dim_produit):
    """Versions de produits du gold (sans le membre « Produit inconnu »)."""
    return (dim_produit.filter(F.col("product_sk") != -1)
            .select("product_id", "product_name", "family", "prix_catalogue_eur",
                    "valid_from", "valid_to", "version"))
