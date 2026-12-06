"""Vérifie le contenu de la couche silver (échantillon J1). Affiche [OK] ou [KO] par contrôle.
Usage : docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/scripts/verifier_silver.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import AnalysisException

spark = (SparkSession.builder.appName("verification_silver")
         .config("spark.sql.session.timeZone", "Europe/Paris").getOrCreate())
B = "hdfs://namenode:8020"
echecs = []


def lire(chemin):
    return spark.read.parquet(f"{B}/{chemin}")


def compter(chemin):
    try:
        return lire(chemin).count()
    except AnalysisException:          # table vide ou absente
        return 0


def verifier(nom, obtenu, attendu):
    ok = obtenu == attendu
    print(f"[{'OK' if ok else 'KO'}] {nom} : {obtenu}" + ("" if ok else f"   (attendu : {attendu})"))
    if not ok:
        echecs.append(nom)


# 1. Égalité propres + rejets + doublons = total bronze
for table, propres in [("produits", "silver/produits"), ("clients", "silver/clients"),
                       ("commandes", "silver/commandes"), ("logs_web", "silver/logs_web")]:
    total = lire(f"bronze/{table}").count()
    somme = compter(propres) + compter(f"rejects/{table}") + compter(f"rejects/{table}_doublons")
    verifier(f"{table} : propres + rejets + doublons = total bronze ({total})", somme, total)

# 2. Produits : SCD type 2
p = lire("silver/produits")
verifier("produits : versions", p.count(), 581)
verifier("produits : produits distincts", p.select("product_id").distinct().count(), 500)
verifier("produits : produits sans exactement 1 version courante",
         p.groupBy("product_id").agg(F.sum(F.col("is_current").cast("int")).alias("n"))
          .filter("n != 1").count(), 0)
verifier("produits : intervalles incohérents (valid_to <= valid_from)",
         p.filter("valid_to IS NOT NULL AND valid_to <= valid_from").count(), 0)
verifier("produits : familles hors des 6 familles",
         p.filter(~F.col("family").isin("Domotique", "Distribution électrique", "Éclairage",
                                        "Automatisme", "Câblage", "Sécurité")).count(), 0)
verifier("produits : historique de P00042",
         [(r.version, str(r.unit_price_eur), str(r.valid_from), str(r.valid_to))
          for r in p.filter("product_id = 'P00042'").orderBy("version").collect()],
         [(1, "49.22", "2025-10-01", "2026-01-09"), (2, "43.62", "2026-01-09", "None")])

# 3. Clients : dédupliqués et pseudonymisés
c = lire("silver/clients")
verifier("clients : lignes", c.count(), 5000)
verifier("clients : identifiants distincts", c.select("customer_id").distinct().count(), 5000)
verifier("clients : colonnes personnelles en clair",
         sorted({"contact_first_name", "contact_last_name", "phone", "email"} & set(c.columns)), [])
verifier("clients : pseudonymes mal formés",
         c.filter("email_hash IS NOT NULL AND length(email_hash) != 64").count(), 0)

# 4. Commandes
cmd = lire("silver/commandes").filter("ingest_date = 'J1'")
verifier("commandes : lignes propres", cmd.count(), 98181)
verifier("commandes : order_id en double", cmd.count() - cmd.select("order_id").distinct().count(), 0)
verifier("commandes : hors janvier 2026",
         cmd.filter("order_ts < '2026-01-01' OR order_ts >= '2026-02-01'").count(), 0)
verifier("commandes : statut, pays, quantité ou prix invalide",
         cmd.filter(~F.col("status").isin("COMPLETED", "SHIPPED", "CANCELLED", "RETURNED")
                    | ~F.col("country").isin("FR", "DE", "ES", "IT", "GB", "US", "PL", "CN", "BE", "NL")
                    | (F.col("quantity") <= 0) | (F.col("unit_price_eur") <= 0)).count(), 0)
verifier("commandes : montant_ligne != quantité × prix",
         cmd.filter(F.col("montant_ligne") != F.col("quantity") * F.col("unit_price_eur")).count(), 0)
verifier("commandes : produits inconnus du référentiel", cmd.filter("NOT fk_produit_ok").count(), 51)
verifier("commandes : clients inconnus du référentiel", cmd.filter("NOT fk_client_ok").count(), 195)
verifier("commandes : quantités atypiques (> 200)", cmd.filter("flag_quantite_atypique").count(), 255)

# 5. Logs web
logs = lire("silver/logs_web").filter("ingest_date = 'J1'")
verifier("logs : lignes propres", logs.count(), 49809)
verifier("logs : horodatage manquant", logs.filter("ts IS NULL").count(), 0)
verifier("logs : colonne ip en clair", "ip" in logs.columns, False)
verifier("logs : erreurs 404", logs.filter("statut = 404").count(), 1732)
verifier("logs : erreurs 500", logs.filter("statut = 500").count(), 499)

# 6. Rejets : chaque ligne a un motif
for t in ["produits", "clients", "commandes", "logs_web"]:
    try:
        verifier(f"rejets {t} : sans motif", lire(f"rejects/{t}").filter("motif_rejet IS NULL").count(), 0)
    except AnalysisException:
        print(f"[--] rejets {t} : aucun rejet")
print("\nRépartition des motifs de rejet des commandes :")
lire("rejects/commandes").groupBy("motif_rejet").count().orderBy(F.desc("count")).show(truncate=False)

# 7. Audit (table du lot 8, config/pipeline.yaml : chemins.audit) : dernière exécution du job silver
audit = lire("audit/executions").filter("job = 'silver'")
derniere = audit.filter(F.col("app_id") == audit.orderBy(F.desc("debut")).first()["app_id"])
verifier("audit : étapes de la dernière exécution silver non OK", derniere.filter("statut != 'OK'").count(), 0)
derniere.select("etape", "statut", "lignes_lues", "lignes_ecrites", "lignes_rejetees", "lignes_doublons",
                "duree_s", "debut").show(truncate=False)

print("TOTAL :", "TOUT EST OK" if not echecs else f"{len(echecs)} contrôle(s) en échec : {echecs}")
spark.stop()
