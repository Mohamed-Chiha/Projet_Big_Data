"""Lecture de la table d'audit : dernières exécutions, détail, échecs, durées par étape.

    docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py
    docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py --job silver --executions 5
    PIPELINE_ENV=local bash scripts/lancer_job.sh scripts/consulter_audit.py

Une exécution = un app_id (identifiant de l'application Spark, le même que dans YARN et le History Server).
"""
import argparse

from pyspark.sql import Window, functions as F
from pyspark.sql.utils import AnalysisException

from src.common.config import chemin, charger_config
from src.common.execution import ajouter_option_env
from src.common.spark import creer_session


def heure(colonne):
    """Horodatage lisible, à l'heure de la session (Europe/Paris)."""
    return F.date_format(colonne, "yyyy-MM-dd HH:mm:ss").alias(colonne)


def executions(audit):
    """Une ligne par exécution : début, durée, nombre d'étapes, statut global (le pire de ses étapes)."""
    gravite = F.when(F.col("statut") == "ERREUR", 3).when(F.col("statut") == "ECART", 2) \
               .when(F.col("statut") == "ARRET", 1).otherwise(0)
    return (audit.groupBy("app_id", "environnement", "job", "jour")
            .agg(F.min("debut").alias("debut"),
                 F.round((F.max("fin").cast("double") - F.min("debut").cast("double")), 1).alias("duree_s"),
                 F.count("*").alias("etapes"),
                 F.sum((F.col("statut").isin("ECART", "ERREUR")).cast("int")).alias("en_echec"),
                 F.max(gravite).alias("g"))
            .withColumn("statut", F.element_at(F.array(*map(F.lit, ["OK", "ARRET", "ECART", "ERREUR"])),
                                               F.col("g") + 1))
            .drop("g"))


def main():
    parser = ajouter_option_env(argparse.ArgumentParser(description="Lecture de la table d'audit"))
    parser.add_argument("--job", default=None, help="bronze, silver, gold, streaming, exemple")
    parser.add_argument("--executions", type=int, default=10, help="nombre d'exécutions listées")
    args = parser.parse_args()

    conf = charger_config(args.env)
    spark = creer_session("consulter_audit", conf)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        audit = spark.read.parquet(chemin(conf, "audit"))
    except AnalysisException:
        print(f"Aucune exécution auditée dans {chemin(conf, 'audit')}")
        return
    if args.job:
        audit = audit.filter(F.col("job") == args.job)
    audit = audit.cache()

    print(f"\n=== Table d'audit {chemin(conf, 'audit')} : {audit.count()} ligne(s) ===")
    print(f"\n--- {args.executions} dernières exécutions")
    executions(audit).orderBy(F.desc("debut")).limit(args.executions) \
        .select(heure("debut"), "job", "jour", "environnement", "statut", "etapes", "en_echec", "duree_s", "app_id") \
        .show(args.executions, truncate=False)

    print("--- Détail de la dernière exécution de chaque job")
    derniere = Window.partitionBy("job").orderBy(F.desc("debut_exec"))
    (audit.withColumn("debut_exec", F.min("debut").over(Window.partitionBy("app_id")))
          .withColumn("rang", F.dense_rank().over(derniere)).filter("rang = 1")
          .orderBy("job", "debut")
          .select("job", "jour", "etape", "statut", "duree_s", "lignes_lues", "lignes_ecrites",
                  "lignes_rejetees", "lignes_doublons", F.substring("message", 1, 60).alias("message"))
          .show(100, truncate=False))

    echecs = audit.filter(~F.col("statut").isin("OK", "ARRET"))
    print(f"--- Étapes en écart ou en erreur : {echecs.count()}")
    if echecs.count():
        (echecs.orderBy(F.desc("debut"))
               .select(heure("debut"), "job", "jour", "etape", "statut",
                       F.substring("message", 1, 80).alias("message"), "journal")
               .show(20, truncate=False))

    # Étapes OK seulement : une étape en erreur s'arrête tôt et fausserait la durée habituelle
    print("--- Durée par étape (secondes), exécutions OK : repère une dérive")
    (audit.filter(F.col("statut") == "OK").groupBy("job", "etape")
          .agg(F.count("*").alias("executions"), F.round(F.avg("duree_s"), 1).alias("moyenne"),
               F.round(F.expr("percentile_approx(duree_s, 0.5)"), 1).alias("mediane"),
               F.round(F.max("duree_s"), 1).alias("max"))
          .orderBy("job", "etape")
          .show(100, truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()
