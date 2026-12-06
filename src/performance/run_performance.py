"""Point d'entrée du lot 7 : préparer le jeu de mesure, lancer le benchmark, mesurer une lecture.
Le tableau de benchmark s'écrit à part, sans Spark : python3 -m src.performance.rapport

Usage : voir scripts/lancer_lot7.sh
"""
import argparse
import json
import os
import time
from datetime import datetime

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.common.config import charger_config, chemin
from src.common.spark import creer_session
from src.performance import diagnostic, jeu, scenarios, stockage
from src.performance import indicateur as I
from src.performance.mesure import mesurer, plan, resumer, taille_dossier


# ---------- Fichier de résultats ----------

def dossier_resultats(conf, args):
    d = args.resultats or conf["performance"]["resultats"]
    os.makedirs(d, exist_ok=True)
    return d


def charger_resultats(d):
    f = os.path.join(d, "resultats.json")
    if os.path.exists(f):
        with open(f, encoding="utf-8") as fichier:
            return json.load(fichier)
    return {"meta": {}, "jeu": {}, "diagnostic": {}, "reference": {}, "scenarios": {}, "lecture": {}}


def sauver_resultats(d, res):
    with open(os.path.join(d, "resultats.json"), "w", encoding="utf-8") as fichier:
        json.dump(res, fichier, indent=2, ensure_ascii=False)


# ---------- Étape 1 : préparer le jeu ----------

def preparer(spark, conf, args):
    p = dict(conf["performance"])
    if args.lignes:
        p["lignes"] = args.lignes
    racine = conf["stockage"] + (args.racine or p["racine"])
    d = dossier_resultats(conf, args)

    if args.source == "silver":
        commandes = jeu.depuis_silver(spark.read.parquet(chemin(conf, "silver", "commandes")), args.facteur)
        versions = jeu.versions_depuis_gold(spark.read.parquet(chemin(conf, "gold", "dim_produit")))
    else:
        commandes, versions = jeu.commandes_synthetiques(spark, p), jeu.versions_produits(spark, p)
    versions.coalesce(1).write.mode("overwrite").parquet(f"{racine}/dim_produit")

    toutes = stockage.ecritures(p["optimise"]["compression"])
    if args.ajouter:      # compléter le jeu (ex. nouvelle compression retenue) sans perdre les mesures
        res = charger_resultats(d)
        a_ecrire = {nom: desc for nom, desc in toutes.items() if nom not in res["jeu"]}
    else:                 # le jeu change : les anciennes mesures n'ont plus de sens
        res = {"meta": {"source": args.source, "date": datetime.now().strftime("%Y-%m-%d %H:%M"),
                        "graine": p["graine"], "produit_chaud": p["produit_chaud"], "mois": p["mois"],
                        "executeurs": spark.conf.get("spark.executor.instances", "?"),
                        "memoire_executeur": spark.conf.get("spark.executor.memory", "?"),
                        "coeurs_executeur": spark.conf.get("spark.executor.cores", "?")},
               "jeu": {}, "diagnostic": {}, "reference": {}, "scenarios": {}, "lecture": {}}
        a_ecrire = toutes
    for nom, description in a_ecrire.items():
        debut = time.perf_counter()
        stockage.ecrire(commandes, racine, nom, p)
        duree = time.perf_counter() - debut
        octets, fichiers = taille_dossier(spark, f"{racine}/{stockage.dossier(nom)}")
        res["jeu"][nom] = {"description": description, "taille_mo": round(octets / 2**20, 1),
                           "fichiers": fichiers, "ecriture_s": round(duree, 1)}
        print(f"[JEU] {nom:<26} {octets / 2**20:8.1f} Mo  {fichiers:4d} fichiers  écrit en {duree:5.1f} s", flush=True)

    # Contrôle sans perte : chaque disposition contient exactement les mêmes commandes
    attendu = res["meta"].get("lignes") or spark.read.parquet(f"{racine}/parquet_snappy").count()
    res["meta"]["lignes"] = attendu
    for nom in a_ecrire:
        lus = stockage.lire(spark, racine, "csv_schema" if nom == "csv" else nom).count()
        statut = "OK" if lus == attendu else "ECART"
        res["jeu"][nom]["lignes"] = lus
        print(f"[{statut}] {nom} : {lus} lignes pour {attendu} attendues", flush=True)
        if lus != attendu:
            raise SystemExit(f"{nom} ne contient pas le même nombre de lignes que le jeu")
    sauver_resultats(d, res)


# ---------- Étape 2 : benchmark ----------

def vers_texte(lignes):
    return [[str(x) for x in ligne] for ligne in lignes]


def mesurer_benchmark(spark, conf, args):
    p = conf["performance"]
    racine = conf["stockage"] + (args.racine or p["racine"])
    d = dossier_resultats(conf, args)
    res = charger_resultats(d)
    repetitions = args.repetitions or p["repetitions"]
    n, debut, fin = p["top_n"], p["periode"]["debut"], p["periode"]["fin"]

    liste = scenarios.liste(p)
    if args.seulement:
        voulus = set(args.seulement.split(","))
        inconnus = voulus - {s.nom for s in liste}
        if inconnus:
            raise SystemExit(f"Scénarios inconnus : {sorted(inconnus)}")
        liste = [s for s in liste if s.nom in voulus]

    versions = spark.read.parquet(f"{racine}/dim_produit")
    spark.range(1000).count()                           # échauffement : démarrage des exécuteurs

    # Diagnostic du skew sur les lignes qui entrent dans la jointure
    for k, v in scenarios.BASE.items():
        spark.conf.set(k, v)
    entree = I.periode_filtree(stockage.lire(spark, racine, "parquet_snappy"), debut, fin)
    t0 = time.perf_counter()
    res["diagnostic"] = {str(np_): diagnostic.diagnostiquer(entree, np_, p["seuil_cle_chaude"], p["salage"]["plafond"])
                         for np_ in (200, p["optimise"]["shuffle_partitions"])}
    res["diagnostic"]["duree_s"] = round(time.perf_counter() - t0, 1)
    diag = res["diagnostic"]["200"]       # les scénarios de skew tournent avec les 200 partitions par défaut
    chaudes, facteur_sel = diag["cles_chaudes"], diag["facteur_salage"]
    print(f"[DIAG] {diag['lignes']} lignes en entrée de jointure, {diag['cles']} produits ; "
          f"{diag['cle_max']} = {100 * diag['part_cle_max']:.1f} % des lignes", flush=True)
    print(f"[DIAG] ratio max/médiane par clé : {diag['ratio_par_cle']:.0f} ; par partition ({diag['partitions']}) : "
          f"{diag['ratio_partitions_avant']:.1f} avant salage, {diag['ratio_partitions_apres_salage']:.1f} après "
          f"(clé chaude répartie sur {facteur_sel} sous-clés)", flush=True)
    print(f"[DIAG] clés chaudes (> {p['seuil_cle_chaude']} x médiane) : {chaudes}", flush=True)

    runs = {s.nom: [] for s in liste}
    plans = {}
    for r in range(repetitions):
        for s in liste:                                  # tour par tour : une dérive du cluster touche tous les scénarios
            for k, v in {**scenarios.BASE, **s.sql}.items():
                spark.conf.set(k, v)
            etat = {}

            def calcul():
                base = I.base_enrichie(stockage.lire(spark, racine, s.disposition), versions, debut, fin,
                                       s.strategie, chaudes, facteur_sel)
                if s.cache:
                    base = base.persist(StorageLevel.MEMORY_AND_DISK)
                sorties = [I.top_produits_par_pays(base, n), I.ca_par_famille(base), I.ca_par_mois(base)][:s.sorties]
                etat["base"], etat["sorties"] = base, sorties
                return [vers_texte(df.collect()) for df in sorties]

            resultat, mesure = mesurer(spark, s.nom, calcul)
            if s.cache:
                etat["base"].unpersist(blocking=True)
            # Toutes les versions doivent rendre exactement le même résultat que la version naïve
            ok = True
            for i, lignes in enumerate(resultat):
                reference = res["reference"].setdefault(str(i), lignes)
                ok = ok and lignes == reference
            mesure["identique"] = ok
            runs[s.nom].append(mesure)
            if s.plan and r == 0:
                plans[s.nom] = plan(etat["sorties"][0])
            detail = f"lu {mesure.get('entree_mo', '?')} Mo, shuffle {mesure.get('shuffle_ecrit_mo', '?')} Mo"
            print(f"[{r + 1}/{repetitions}] {s.nom:<24} {mesure['duree_s']:7.1f} s  ({detail})  "
                  f"{'résultat identique' if ok else 'RÉSULTAT DIFFÉRENT'}", flush=True)
        for s in liste:                                  # sauvegarde à chaque tour : rien n'est perdu si le job s'arrête
            res["scenarios"][s.nom] = {"serie": s.serie, "levier": s.levier, "description": s.description,
                                       "disposition": s.disposition, "strategie": s.strategie,
                                       "runs": runs[s.nom], **resumer([m["duree_s"] for m in runs[s.nom]])}
        sauver_resultats(d, res)

    os.makedirs(os.path.join(d, "explain"), exist_ok=True)
    for nom, texte in plans.items():
        s = next(x for x in liste if x.nom == nom)
        with open(os.path.join(d, "explain", f"{nom}.txt"), "w", encoding="utf-8") as f:
            f.write(f"== {nom} : {s.description}\n== disposition {s.disposition}, jointure {s.strategie}, réglages {s.sql or 'par défaut'}\n\n{texte}")
    faux = [nom for nom, v in res["scenarios"].items() if not all(m["identique"] for m in v["runs"])]
    print(f"[{'OK' if not faux else 'KO'}] tous les scénarios rendent le même résultat que la version naïve"
          + (f" (écarts : {faux})" if faux else ""), flush=True)


# ---------- Mesure de lecture (comparaison réplication / erasure coding) ----------

def mesurer_lecture(spark, conf, args):
    d = dossier_resultats(conf, args)
    res = charger_resultats(d)
    repetitions = args.repetitions or conf["performance"]["repetitions"]
    for paire in args.dossiers.split(","):
        nom, dossier = paire.split("=")
        df = spark.read.parquet(f"{conf['stockage']}{dossier}")
        lignes = df.count()    # hors mesure : lu dans les pieds de page des fichiers
        mesures = []
        for _ in range(repetitions):
            # Balayage de toutes les colonnes (écriture « noop » : tout est lu et décodé, rien n'est écrit).
            # Un count + sum ne lirait qu'une colonne et ne dirait rien de la lecture d'un fichier entier.
            _, m = mesurer(spark, f"lecture_{nom}", lambda: df.write.format("noop").mode("overwrite").save())
            mesures.append(m)
        res["lecture"][nom] = {"dossier": dossier, "lignes": lignes, "runs": mesures,
                               **resumer([m["duree_s"] for m in mesures])}
        print(f"[LECTURE] {nom:<8} {res['lecture'][nom]['mediane_s']:6.2f} s (médiane de {repetitions}) "
              f"pour {lignes} lignes, toutes colonnes", flush=True)
    sauver_resultats(d, res)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("etape", choices=["preparer", "mesurer", "lecture"])
    parser.add_argument("--source", choices=["synthetique", "silver"], default="synthetique")
    parser.add_argument("--facteur", type=int, default=40, help="source silver : nombre de copies")
    parser.add_argument("--lignes", type=int, help="remplace performance.lignes (essais rapides)")
    parser.add_argument("--racine", help="remplace performance.racine")
    parser.add_argument("--resultats", help="remplace performance.resultats")
    parser.add_argument("--ajouter", action="store_true", help="preparer : n'écrit que les dispositions manquantes")
    parser.add_argument("--repetitions", type=int)
    parser.add_argument("--seulement", help="scénarios à (re)mesurer, séparés par des virgules")
    parser.add_argument("--dossiers", help="étape lecture : nom=/chemin/hdfs,nom=/chemin/hdfs")
    args = parser.parse_args()

    conf = charger_config()
    spark = creer_session(f"lot7_{args.etape}", conf)
    {"preparer": preparer, "mesurer": mesurer_benchmark, "lecture": mesurer_lecture}[args.etape](spark, conf, args)
    spark.stop()


if __name__ == "__main__":
    main()
