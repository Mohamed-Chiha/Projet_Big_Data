"""Vérifie les sorties du streaming capteurs en refaisant le calcul en batch sur les
fichiers déposés dans /landing/capteurs. Affiche [OK] ou [KO] par contrôle.
Usage : docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/verifier_streaming.sh
"""
from pyspark.sql import functions as F

from src.common.config import charger_config, chemin
from src.common.spark import creer_session
from src.streaming import capteurs as C

conf = charger_config()
spark = creer_session("verification_streaming", conf)
s = conf["streaming"]
lire = lambda zone, table: spark.read.parquet(chemin(conf, zone, table)).drop("batch_id")
echecs = []


def verifier(nom, obtenu, attendu):
    ok = obtenu == attendu
    print(f"[{'OK' if ok else 'KO'}] {nom} : {obtenu}" + ("" if ok else f"   (attendu : {attendu})"))
    if not ok:
        echecs.append(nom)


brut = (spark.read.schema(C.SCHEMA)
        .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(chemin(conf, "landing", "capteurs"))
        .withColumn("fichier", F.input_file_name())
        .cache())
valides, rejets = C.preparer(brut)
uniques = valides.dropDuplicates(["event_id"]).cache()
n_total, n_rejets, n_valides, n_uniques = brut.count(), rejets.count(), valides.count(), uniques.count()

silver = lire("silver", "capteurs")
n_silver = silver.count()
n_tardifs = n_uniques - n_silver
print(f"[INFO] {n_total} lignes déposées = {n_uniques} uniques + {n_rejets} rejets "
      f"+ {n_valides - n_uniques} doublons")
print(f"[INFO] retard max dans le silver : {silver.agg(F.max('retard_s')).first()[0]} s")

verifier("rejets : même nombre qu'en batch", lire("rejets", "capteurs").count(), n_rejets)
verifier("rejets : tous ont un motif",
         lire("rejets", "capteurs").filter("motif_rejet IS NULL OR motif_rejet = ''").count(), 0)
verifier("silver : event_id uniques", silver.select("event_id").distinct().count(), n_silver)
verifier("silver : aucun événement tardif ignoré", n_tardifs, 0)
verifier("total = propres + rejets + doublons + tardifs",
         n_silver + n_rejets + (n_valides - n_uniques) + n_tardifs, n_total)

al = lire("gold", "capteurs_alertes")
verifier("alertes : même nombre qu'en batch", al.count(), C.alertes(uniques, s["seuils"]).count())
verifier("alertes : event_id uniques", al.select("event_id").distinct().count(), al.count())

# Fenêtres : en mode append, une fenêtre n'est écrite qu'une fois fermée par le watermark.
# Celles écrites doivent être identiques au calcul batch.
fen = lire("gold", "capteurs_fenetres")
cle = ["debut", "machine_id", "metric"]
verifier("fenêtres : une seule ligne par fenêtre, machine et métrique",
         fen.select(*cle).distinct().count(), fen.count())
attendu = C.agregats(uniques, s["fenetre"], s["seuils"])
ecarts = (fen.alias("f").join(attendu.alias("a"), cle, "left")
          .filter("a.nb_mesures IS NULL OR f.nb_mesures != a.nb_mesures OR f.moyenne != a.moyenne "
                  "OR f.maximum != a.maximum OR f.nb_depassements != a.nb_depassements")
          .count())
verifier("fenêtres : identiques au calcul batch", ecarts, 0)
fermees = (attendu.join(fen.select(*cle), cle, "left_anti")
           .agg(F.date_format(F.min("debut"), "yyyy-MM-dd HH:mm")).first()[0])
print(f"[INFO] {fen.select('debut').distinct().count()} minutes écrites ; "
      f"pas encore fermées par le watermark : à partir de {fermees}")

spark.stop()
if echecs:
    raise SystemExit(f"{len(echecs)} contrôle(s) en échec : {echecs}")
print("Tous les contrôles sont OK.")
