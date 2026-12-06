"""Mesure d'un calcul Spark : durée, octets lus, shuffle, déséquilibre entre tâches.

Les métriques viennent de l'API REST de l'interface Spark du driver (même source que l'onglet Stages).
Chaque mesure est rattachée à ses jobs par un « job group » : plusieurs actions d'un même scénario s'additionnent.
"""
import contextlib
import io
import json
import time
import urllib.error
import urllib.request
import uuid
from statistics import median

MO = 1024 * 1024


def _api(sc, chemin):
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/{chemin}"
    return json.load(urllib.request.urlopen(url, timeout=10))


def _jobs_du_groupe(sc, groupe, attente=5.0):
    """Les événements arrivent à l'API un instant après la fin de l'action : on attend les jobs terminés."""
    fin = time.time() + attente
    while True:
        jobs = [j for j in _api(sc, "jobs") if j.get("jobGroup") == groupe]
        if jobs and all(j["status"] != "RUNNING" for j in jobs) or time.time() > fin:
            return jobs
        time.sleep(0.2)


def metriques(sc, groupe):
    """Totaux des stages du groupe. Dictionnaire vide si l'interface Spark n'est pas joignable."""
    try:
        jobs = _jobs_du_groupe(sc, groupe)
        stages = []
        for i in sorted({i for j in jobs for i in j["stageIds"]}):
            try:   # un stage « sauté » (résultat déjà en cache ou en shuffle) n'a pas de métriques
                stages += [s for s in _api(sc, f"stages/{i}") if s["status"] == "COMPLETE"]
            except urllib.error.HTTPError:
                continue
        if not stages:
            return {}
        # Déséquilibre entre tâches : on regarde le stage qui a le plus travaillé (celui qui compte)
        principal = max(stages, key=lambda s: s["executorRunTime"])
        ratio = tache_max = tache_med = None
        if principal["numCompleteTasks"] >= 4:
            q = _api(sc, f"stages/{principal['stageId']}/{principal['attemptId']}/taskSummary?quantiles=0.5,1.0")
            med, maxi = q["executorRunTime"]
            ratio = round(maxi / med, 1) if med else None
            tache_max, tache_med = round(maxi / 1000, 2), round(med / 1000, 2)
        return {
            "taches": sum(s["numCompleteTasks"] for s in stages),
            "entree_mo": round(sum(s["inputBytes"] for s in stages) / MO, 1),
            "lignes_lues": sum(s["inputRecords"] for s in stages),
            "shuffle_ecrit_mo": round(sum(s["shuffleWriteBytes"] for s in stages) / MO, 1),
            "shuffle_lu_mo": round(sum(s["shuffleReadBytes"] for s in stages) / MO, 1),
            "debord_disque_mo": round(sum(s["diskBytesSpilled"] for s in stages) / MO, 1),
            "tache_max_s": tache_max,
            "tache_mediane_s": tache_med,
            "ratio_taches_max_mediane": ratio,
        }
    except Exception as e:   # noqa: BLE001 : la mesure est un bonus, la durée reste valable
        print(f"[INFO] métriques indisponibles : {e}")
        return {}


def mesurer(spark, nom, calcul):
    """Exécute `calcul()` et renvoie (résultat, mesure). La durée inclut la lecture et la planification."""
    sc = spark.sparkContext
    groupe = f"{nom}-{uuid.uuid4().hex[:6]}"
    sc.setJobGroup(groupe, nom)
    debut = time.perf_counter()
    resultat = calcul()
    duree = time.perf_counter() - debut
    mesure = {"duree_s": round(duree, 2)}
    mesure.update(metriques(sc, groupe))
    sc.setLocalProperty("spark.jobGroup.id", None)
    return resultat, mesure


def resumer(durees):
    return {"mediane_s": round(median(durees), 2), "min_s": round(min(durees), 2), "max_s": round(max(durees), 2)}


def plan(df):
    """Plan d'exécution formaté (le texte que produit df.explain("formatted"))."""
    sortie = io.StringIO()
    with contextlib.redirect_stdout(sortie):
        df.explain("formatted")
    return sortie.getvalue()


def taille_dossier(spark, chemin):
    """(octets, nombre de fichiers) d'un dossier HDFS, comme `hdfs dfs -du -s`."""
    hadoop = spark._jvm.org.apache.hadoop.fs
    p = hadoop.Path(chemin)
    resume = p.getFileSystem(spark._jsc.hadoopConfiguration()).getContentSummary(p)
    return resume.getLength(), resume.getFileCount()
