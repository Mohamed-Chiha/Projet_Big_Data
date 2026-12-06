"""Point d'entrée du streaming capteurs. Trois requêtes, chacune avec son checkpoint :
  rejets     -> /rejects/capteurs          lignes écartées, avec motif
  evenements -> /silver/capteurs            événements valides, sans doublon
                /gold/capteurs_alertes      mesures au-dessus du seuil
  fenetres   -> /gold/capteurs_fenetres     agrégats par minute, machine et métrique

Usage : voir scripts/lancer_streaming.sh
"""
import argparse
import time
from datetime import datetime

from pyspark.sql import functions as F

from src.common.audit import ecrire_audit
from src.common.config import charger_config, chemin
from src.common.spark import creer_session
from src.common.qualite import compter, vers_rejets
from src.streaming import capteurs as C


def ecrire_par_lot(*sorties):
    """foreachBatch idempotent : chaque micro-lot va dans sa partition batch_id, en overwrite.
    Si le job s'arrête entre l'écriture et le commit du checkpoint, Spark rejoue le même
    batch_id au redémarrage et remplace la partition au lieu d'ajouter des lignes."""
    def _ecrire(df, batch_id):
        df.persist()
        for chemin_sortie, transformer in sorties:
            sortie = transformer(df) if transformer else df
            (sortie.withColumn("batch_id", F.lit(batch_id))
                   .write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
                   .partitionBy("batch_id").parquet(chemin_sortie))
        df.unpersist()
    return _ecrire


def demarrer(spark, conf, args):
    s = conf["streaming"]
    source = chemin(conf, "landing", "capteurs")

    def requete(nom, df, sorties, mode="append"):
        w = (df.writeStream.queryName(nom).outputMode(mode)
             .foreachBatch(ecrire_par_lot(*sorties))
             .option("checkpointLocation", chemin(conf, "checkpoints", f"capteurs/{nom}")))
        w = w.trigger(availableNow=True) if args.une_fois else w.trigger(processingTime=s["declencheur"])
        return w.start()

    def flux():
        return C.preparer(C.lire(spark, source, args.fichiers_par_lot))

    _, rejets = flux()
    valides, _ = flux()
    evenements = C.dedupliquer(valides, s["watermark"]).select(*C.COLONNES_EVENEMENT)
    valides, _ = flux()
    fenetres = C.agregats(C.dedupliquer(valides, s["watermark"]), s["fenetre"], s["seuils"])

    return [
        requete("rejets", vers_rejets(rejets), [(chemin(conf, "rejets", "capteurs"), None)]),
        requete("evenements", evenements, [
            (chemin(conf, "silver", "capteurs"), None),
            (chemin(conf, "gold", "capteurs_alertes"), lambda df: C.alertes(df, s["seuils"])),
        ]),
        requete("fenetres", fenetres, [(chemin(conf, "gold", "capteurs_fenetres"), None)]),
    ]


def bilan(requetes):
    """Totaux depuis le démarrage, à partir des progressions de chaque requête."""
    out = {}
    for q in requetes:
        lus = sum(p["numInputRows"] for p in q.recentProgress)
        tardifs = sum(op.get("numRowsDroppedByWatermark", 0)
                      for p in q.recentProgress for op in p.get("stateOperators", []))
        out[q.name] = {"lus": lus, "tardifs": tardifs, "lots": len(q.recentProgress)}
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--une-fois", action="store_true",
                        help="traite les fichiers déjà déposés puis s'arrête (trigger availableNow)")
    parser.add_argument("--duree", type=int, default=0, help="secondes avant arrêt, 0 = Ctrl+C")
    parser.add_argument("--fichiers-par-lot", type=int, default=None)
    args = parser.parse_args()

    conf = charger_config()
    spark = creer_session("streaming_capteurs", conf)
    # 100 par défaut : trop peu pour faire le bilan d'un flux de plus de 15 min
    spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", 2000)
    debut = datetime.now()
    requetes = demarrer(spark, conf, args)
    statut = "OK"
    try:
        if args.une_fois:
            for q in requetes:
                q.awaitTermination()
        else:
            fin = time.time() + args.duree if args.duree else None
            while all(q.isActive for q in requetes) and (fin is None or time.time() < fin):
                time.sleep(10)
                for nom, b in bilan(requetes).items():
                    print(f"[{datetime.now():%H:%M:%S}] {nom} : {b['lus']} lignes lues, "
                          f"{b['tardifs']} tardives ignorées")
    except KeyboardInterrupt:
        statut = "ARRET"
    finally:
        for q in requetes:
            if q.exception():
                statut = f"ERREUR {q.name}: {q.exception()}"[:500]
            q.stop()

    b = bilan(requetes)
    for nom, x in b.items():
        print(f"[{statut[:6]}] {nom} : {x['lots']} micro-lots, {x['lus']} lignes lues, "
              f"{x['tardifs']} tardives ignorées")
    ecrire_audit(spark, conf, "streaming_capteurs", "flux", debut, statut,
                 {"total": b["rejets"]["lus"],
                  "propres": compter(spark, chemin(conf, "silver", "capteurs")),
                  "rejets": compter(spark, chemin(conf, "rejets", "capteurs"))})
    spark.stop()
    if statut.startswith("ERREUR"):
        raise SystemExit(statut)


if __name__ == "__main__":
    main()
