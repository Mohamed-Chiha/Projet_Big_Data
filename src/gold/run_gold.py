"""Point d'entrée de la couche gold : recalcul complet à partir du silver.

Usage : voir scripts/lancer_gold.sh
"""
from datetime import datetime

from pyspark.sql import functions as F

from src.common.audit import ecrire_audit
from src.common.config import charger_config, chemin
from src.common.spark import creer_session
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


def main():
    conf = charger_config()
    g = conf["gold"]
    spark = creer_session("gold", conf)
    debut = datetime.now()
    lire = lambda zone, table: spark.read.parquet(chemin(conf, zone, table))

    # Dimensions
    ecrire(DIM.dim_date(spark, g["calendrier"]["debut"], g["calendrier"]["fin"]), conf, "dim_date")
    ecrire(DIM.dim_produit(spark, lire("silver", "produits")), conf, "dim_produit")
    ecrire(DIM.dim_client(lire("silver", "clients")), conf, "dim_client")
    ecrire(DIM.dim_pays(spark), conf, "dim_pays")
    dim_date, dim_produit, dim_client = (lire("gold", t) for t in ("dim_date", "dim_produit", "dim_client"))

    # Table de faits (partitionnée par mois : les indicateurs filtrent souvent par période)
    commandes = lire("silver", "commandes")
    ecrire(fait_ventes(commandes, dim_produit), conf, "fait_ventes", partition="annee_mois")
    fait = lire("gold", "fait_ventes")
    n_commandes, n_fait = commandes.count(), fait.count()

    # Indicateurs
    logs = lire("silver", "logs_web")
    kpis = {
        "kpi_ca_jour_pays": K.ca_jour_pays(fait),
        "kpi_top_produits_pays": K.top_produits_par_pays(fait, dim_produit, g["top_n"]),
        "kpi_ca_moyenne_mobile": K.ca_moyenne_mobile(fait, dim_date, g["fenetre_moyenne_mobile"]),
        "kpi_remise_famille": K.remise_par_famille(fait, dim_produit),
        "kpi_annulation_canal": K.annulation_par_canal(fait),
        "kpi_ca_segment": K.ca_par_segment(fait, dim_client),
        "kpi_erreurs_web_jour": K.erreurs_web_jour(logs),
        "kpi_incidents_web": K.incidents_web(logs, g["incident"]["k_sigma"], g["incident"]["min_erreurs_5xx"]),
    }
    for nom, df in kpis.items():
        ecrire(df, conf, nom)
        print(f"[OK] {nom} : {lire('gold', nom).count()} lignes")

    ok = n_fait == n_commandes
    statut = "OK" if ok else "ECART"
    print(f"[{statut}] fait_ventes : {n_fait} lignes pour {n_commandes} commandes silver")
    # date_format côté Spark : l'heure reste à l'heure de Paris (collect() convertirait
    # les timestamps dans le fuseau du système, UTC dans le conteneur)
    incidents = (lire("gold", "kpi_incidents_web").filter("est_incident")
                 .select(F.date_format("heure", "yyyy-MM-dd HH:mm:ss")).collect())
    print(f"[INFO] incidents web détectés : {[r[0] for r in incidents]}")
    ecrire_audit(spark, conf, "gold", "toutes", debut, statut,
                 {"total": n_commandes, "propres": n_fait, "rejets": 0, "doublons": 0})
    spark.stop()
    if not ok:
        raise SystemExit("La table de faits n'a pas le même nombre de lignes que le silver")


if __name__ == "__main__":
    main()