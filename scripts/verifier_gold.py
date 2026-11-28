"""Vérifie la couche gold sur l'échantillon J1. Affiche [OK] ou [KO] par contrôle.
Usage : docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/scripts/verifier_gold.py
"""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("verification_gold")
         .config("spark.sql.session.timeZone", "Europe/Paris").getOrCreate())
B = "hdfs://namenode:8020"
lire = lambda p: spark.read.parquet(f"{B}/{p}")
echecs = []


def verifier(nom, obtenu, attendu, tolerance=None):
    if tolerance is not None and obtenu is not None:
        ok = abs(float(obtenu) - float(attendu)) <= tolerance
    else:
        ok = obtenu == attendu
    print(f"[{'OK' if ok else 'KO'}] {nom} : {obtenu}" + ("" if ok else f"   (attendu : {attendu})"))
    if not ok:
        echecs.append(nom)


fait = lire("gold/fait_ventes")
dim_p = lire("gold/dim_produit")

# Modèle en étoile
verifier("fait : lignes = commandes silver", fait.count(), lire("silver/commandes").count())
verifier("fait : order_id uniques", fait.select("order_id").distinct().count(), fait.count())
verifier("fait : produits inconnus (product_sk = -1)", fait.filter("product_sk = -1").count(), 51)
verifier("fait : clés produit absentes de dim_produit",
         fait.join(dim_p, "product_sk", "left_anti").count(), 0)
verifier("fait : clés date absentes de dim_date",
         fait.join(lire("gold/dim_date"), "date_key", "left_anti").count(), 0)
verifier("dim_date : jours", lire("gold/dim_date").count(), 457)

# Prix applicable (SCD2) : avec la bonne version, jamais facturé au-dessus du catalogue
verifier("SCD2 : lignes facturées au-dessus du prix catalogue applicable",
         fait.filter("prix_facture_eur > prix_catalogue_eur").count(), 0)
courant = dim_p.filter("is_current AND product_sk != -1").select("product_id", F.col("prix_catalogue_eur").alias("prix_courant"))
n = (fait.filter("NOT est_annulee").join(courant, "product_id")
     .filter("prix_facture_eur > prix_courant").count())
print(f"[INFO] pour comparaison, avec le prix COURANT au lieu du prix applicable : {n} lignes "
      f"seraient facturées au-dessus du catalogue (attendu ~7012)")

# Indicateurs ventes
ca = lire("gold/kpi_ca_jour_pays")
verifier("CA total hors annulées (€)", ca.agg(F.sum("ca_eur")).first()[0], 110805798.08, 0.01)
verifier("CA France (€)", ca.filter("code_pays = 'FR'").agg(F.sum("ca_eur")).first()[0], 32261777.28, 0.01)
top_fr = [r["product_id"] for r in lire("gold/kpi_top_produits_pays").filter("code_pays = 'FR'").orderBy("rang").collect()]
verifier("Top 5 France", top_fr, ["P00042", "P00038", "P00002", "P00001", "P00021"])
mm = {str(r["order_date"]): r["ca_moyenne_mobile_eur"] for r in lire("gold/kpi_ca_moyenne_mobile").collect()}
verifier("moyenne mobile : jours sans fenêtre complète", sum(v is None for v in mm.values()), 6)
verifier("moyenne mobile au 07/01 (€)", mm["2026-01-07"], 3691922.56, 0.01)
verifier("moyenne mobile au 31/01 (€)", mm["2026-01-31"], 3628163.07, 0.01)
rem = {r["family"]: r["remise_pct"] for r in lire("gold/kpi_remise_famille").collect()}
verifier("remise moyenne Câblage (%)", rem.get("Câblage"), 1.20, 0.011)
verifier("remise moyenne Sécurité (%)", rem.get("Sécurité"), 0.92, 0.011)
ann = {r["channel"]: r["taux_annulation_pct"] for r in lire("gold/kpi_annulation_canal").collect()}
verifier("taux d'annulation web (%)", ann.get("web"), 5.03, 0.011)
seg = {r["segment"]: r["ca_eur"] for r in lire("gold/kpi_ca_segment").collect()}
verifier("CA des clients inconnus (€)", seg.get("Client inconnu"), 210481.98, 0.01)

# Indicateurs web
err = {str(r["log_date"]): r for r in lire("gold/kpi_erreurs_web_jour").collect()}
verifier("erreurs 500 le 07/01", err["2026-01-07"]["nb_500"], 22)
verifier("taux 404 le 31/01 (%)", err["2026-01-31"]["taux_404_pct"], 4.46, 0.001)
inc = [r[0] for r in lire("gold/kpi_incidents_web").filter("est_incident")
       .select(F.date_format("heure", "yyyy-MM-dd HH:mm:ss")).collect()]   # heure de Paris
verifier("incidents détectés", inc, ["2026-01-07 14:00:00"])

# Diagnostic du déséquilibre de clé (pour le lot 7)
par_produit = fait.groupBy("product_id").count()
mx = par_produit.agg(F.max("count")).first()[0]
med = par_produit.agg(F.percentile_approx("count", 0.5)).first()[0]
print(f"[INFO] skew : max {mx} lignes / médiane {med} = ratio {mx / med:.0f}")

print("\nAperçu :")
lire("gold/kpi_top_produits_pays").filter("code_pays = 'FR'").orderBy("rang").show(truncate=False)
lire("gold/kpi_incidents_web").filter("heure >= '2026-01-07 12:00' AND heure < '2026-01-07 17:00'").show()
print("TOTAL :", "TOUT EST OK" if not echecs else f"{len(echecs)} contrôle(s) en échec : {echecs}")
spark.stop()