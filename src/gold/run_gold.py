"""Point d'entrée de la couche gold : recalcul complet à partir du silver.

Usage : voir scripts/lancer_gold.sh (en local : PIPELINE_ENV=local, voir config/local.yaml)

Chaque table écrite est une étape de la table d'audit (lignes écrites, durée). Les dimensions
et la table de faits sont bloquantes : sans elles, les indicateurs n'ont pas de sens. Un
indicateur en erreur n'empêche pas de calculer les autres.
"""
import argparse

from pyspark.sql import functions as F

from src.common.config import chemin
from src.common.execution import ajouter_option_env, lancer_job
from src.gold import dimensions as DIM
from src.gold import indicateurs as K
from src.gold.faits import fait_ventes


def ecrire(df, conf, nom, partition=None):
    """Recalcul complet : la table entière est remplacée (mode « static »)."""
    if partition:
        (df.write.mode("overwrite").option("partitionOverwriteMode", "static")
           .partitionBy(partition).parquet(chemin(conf, "gold", nom)))
    else:
        # Petites tables : un seul fichier
        df.coalesce(1).write.mode("overwrite").parquet(chemin(conf, "gold", nom))


def lancer(spark, conf, suivi):
    g = conf["gold"]
    lire = lambda zone, table: spark.read.parquet(chemin(conf, zone, table))   # noqa: E731

    def table(nom, construire, bloquante=True):
        with suivi.etape(nom, bloquante=bloquante) as e:
            ecrire(construire(), conf, nom)
            e.compter(ecrites=lire("gold", nom).count())

    # Dimensions
    table("dim_date", lambda: DIM.dim_date(spark, g["calendrier"]["debut"], g["calendrier"]["fin"]))
    table("dim_produit", lambda: DIM.dim_produit(spark, lire("silver", "produits")))
    table("dim_client", lambda: DIM.dim_client(lire("silver", "clients")))
    table("dim_pays", lambda: DIM.dim_pays(spark))
    dim_date, dim_produit, dim_client = (lire("gold", t) for t in ("dim_date", "dim_produit", "dim_client"))

    # Table de faits (partitionnée par mois : les indicateurs filtrent souvent par période)
    with suivi.etape("fait_ventes") as e:
        commandes = lire("silver", "commandes")
        ecrire(fait_ventes(commandes, dim_produit), conf, "fait_ventes", partition="annee_mois")
        e.compter(lues=commandes.count(), ecrites=lire("gold", "fait_ventes").count())
        if e.ecrites != e.lues:
            e.ecart("la table de faits n'a pas une ligne par commande silver")
    fait = lire("gold", "fait_ventes")

    # Indicateurs
    logs = lire("silver", "logs_web")
    kpis = {
        "kpi_ca_jour_pays": lambda: K.ca_jour_pays(fait),
        "kpi_top_produits_pays": lambda: K.top_produits_par_pays(fait, dim_produit, g["top_n"]),
        "kpi_ca_moyenne_mobile": lambda: K.ca_moyenne_mobile(fait, dim_date, g["fenetre_moyenne_mobile"]),
        "kpi_remise_famille": lambda: K.remise_par_famille(fait, dim_produit),
        "kpi_annulation_canal": lambda: K.annulation_par_canal(fait),
        "kpi_ca_segment": lambda: K.ca_par_segment(fait, dim_client),
        "kpi_erreurs_web_jour": lambda: K.erreurs_web_jour(logs),
        "kpi_incidents_web": lambda: K.incidents_web(logs, g["incident"]["k_sigma"],
                                                     g["incident"]["min_erreurs_5xx"]),
    }
    for nom, construire in kpis.items():
        table(nom, construire, bloquante=False)

    # date_format côté Spark : l'heure reste à l'heure de Paris (collect() convertirait
    # les timestamps dans le fuseau du système, UTC dans le conteneur)
    if "kpi_incidents_web" not in suivi.echecs:
        incidents = (lire("gold", "kpi_incidents_web").filter("est_incident")
                     .select(F.date_format("heure", "yyyy-MM-dd HH:mm:ss")).collect())
        suivi.journal.info("incidents web détectés : %s", [r[0] for r in incidents])


def main():
    parser = ajouter_option_env(argparse.ArgumentParser())
    args = parser.parse_args()
    lancer_job("gold", "toutes", lancer, env=args.env, appli="gold")


if __name__ == "__main__":
    main()
