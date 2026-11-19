"""Point d'entrée de la couche silver.

Usage (dans le conteneur client) : voir scripts/lancer_silver.sh
    spark-submit --py-files /tmp/src.zip src/silver/run_silver.py --jour J1
"""
import argparse
import traceback
from datetime import datetime

from src.common.audit import ecrire_audit
from src.common.config import charger_config
from src.common.spark import creer_session
from src.silver import clients, commandes, logs_web, produits

# L'ordre compte : commandes a besoin des référentiels produits et clients
JOBS = {"produits": produits.executer, "clients": clients.executer,
        "commandes": commandes.executer, "logs_web": logs_web.executer}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jour", required=True, help="J1, J2 ou J3")
    parser.add_argument("--tables", default=",".join(JOBS), help="liste séparée par des virgules")
    args = parser.parse_args()

    conf = charger_config()
    spark = creer_session(f"silver_{args.jour}", conf)
    erreurs = 0
    for table in args.tables.split(","):
        debut = datetime.now()
        try:
            c = JOBS[table](spark, conf, args.jour)
            ok = c["total"] == c["propres"] + c["rejets"] + c["doublons"]
            statut = "OK" if ok else "ECART"
        except Exception as e:                                   # noqa: BLE001 — tracé dans l'audit
            traceback.print_exc()
            c, ok, statut = {}, False, f"ERREUR {type(e).__name__}: {e}"[:500]
        ecrire_audit(spark, conf, table, args.jour, debut, statut, c)
        print(f"[{statut[:6]}] {table} : total={c.get('total')} = propres {c.get('propres')} "
              f"+ rejets {c.get('rejets')} + doublons {c.get('doublons')}")
        erreurs += not ok

    spark.stop()
    if erreurs:
        raise SystemExit(f"{erreurs} table(s) en écart ou en erreur")


if __name__ == "__main__":
    main()