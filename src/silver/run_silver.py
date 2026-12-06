"""Point d'entrée de la couche silver.

Usage (dans le conteneur client) : voir scripts/lancer_silver.sh
    spark-submit --py-files /tmp/src.zip src/silver/run_silver.py --jour J1 [--env local]

Chaque table est une étape de la table d'audit : lues = lignes bronze du périmètre,
écrites = lignes propres, plus rejets et doublons. Contrôle : lues = écrites + rejets + doublons.
"""
import argparse

from src.common.execution import ajouter_option_env, lancer_job
from src.silver import clients, commandes, logs_web, produits

# L'ordre compte : commandes a besoin des référentiels produits et clients
JOBS = {"produits": produits.executer, "clients": clients.executer,
        "commandes": commandes.executer, "logs_web": logs_web.executer}


def lancer(spark, conf, jour, suivi, tables=tuple(JOBS)):
    """Une table en erreur n'arrête pas les suivantes ; le job finit quand même en échec."""
    for table in tables:
        with suivi.etape(table, bloquante=False) as e:
            c = JOBS[table](spark, conf, jour)
            e.compter(lues=c["total"], ecrites=c["propres"], rejetees=c["rejets"], doublons=c["doublons"])
            if c["total"] != c["propres"] + c["rejets"] + c["doublons"]:
                e.ecart("lignes lues différentes de propres + rejets + doublons")


def main():
    parser = ajouter_option_env(argparse.ArgumentParser())
    parser.add_argument("--jour", required=True, help="J1, J2 ou J3")
    parser.add_argument("--tables", default=",".join(JOBS), help="liste séparée par des virgules")
    args = parser.parse_args()
    tables = args.tables.split(",")
    inconnues = sorted(set(tables) - set(JOBS))
    if inconnues:
        parser.error(f"tables inconnues {inconnues} ; choisir parmi {list(JOBS)}")
    lancer_job("silver", args.jour, lambda spark, conf, suivi: lancer(spark, conf, args.jour, suivi, tables),
               env=args.env, appli=f"silver_{args.jour}")


if __name__ == "__main__":
    main()
