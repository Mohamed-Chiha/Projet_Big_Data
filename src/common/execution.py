"""Squelette commun des jobs : configuration, journal, session Spark, audit et code retour.

    def corps(spark, conf, suivi):
        with suivi.etape("ma_table") as e:
            ...

    if __name__ == "__main__":
        lancer_job("gold", "toutes", corps)

Le job se termine en erreur (code retour non nul) si une étape est en écart ou en erreur :
un enchaînement de jobs (script, ordonnanceur) s'arrête au premier échec.
"""
from src.common.audit import Suivi
from src.common.config import charger_config, environnements
from src.common.journal import creer_journal
from src.common.spark import creer_session


def ajouter_option_env(parser):
    """Option --env commune : remplace PIPELINE_ENV pour un lancement."""
    parser.add_argument("--env", choices=environnements(), default=None,
                        help="environnement (config/<env>.yaml) ; défaut : PIPELINE_ENV, sinon cluster")
    return parser


def lancer_job(job, jour, corps, env=None, appli=None):
    conf = charger_config(env)
    journal = creer_journal(job, conf)
    journal.info("environnement %s : stockage %s, Spark %s", conf["environnement"],
                 conf["stockage"], conf["spark"]["master"])
    spark = creer_session(appli or f"{job}_{jour}", conf)
    try:
        with Suivi(spark, conf, job, jour, journal) as suivi:
            corps(spark, conf, suivi)
    finally:
        spark.stop()
    if suivi.echecs:
        raise SystemExit(f"{job} {jour} : étape(s) en écart ou en erreur : {', '.join(suivi.echecs)}")
    return suivi
