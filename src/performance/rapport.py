"""Tableau de benchmark du lot 7, écrit en Markdown à partir de resultats.json.

Chaque levier est comparé à sa référence : le naïf pour le format, la version Parquet snappy
pour les leviers qui s'y ajoutent (compression, partitionnement, shuffle, skew). Ainsi le gain
affiché est celui du levier seul, sans l'effet du format. L'impact de chaque levier dans la version
optimisée se lit à part, dans la table des retraits.
"""
import argparse
import json
import os

from src.common.config import charger_config

REFERENCE = {"format": "naif", "compression": "format_parquet", "partitionnement": "format_parquet",
             "shuffle": "format_parquet", "skew": "format_parquet"}
TITRES = {"format": "Format", "compression": "Compression", "partitionnement": "Partitionnement du stockage",
          "shuffle": "Partitions de shuffle", "skew": "Skew", "aqe": "AQE", "reference": "Référence"}
PARCOURS = [("naif", "Version naïve"), ("format_parquet", "+ format Parquet"),
            ("stockage_mois_compact", "+ partitionnement par mois"), ("cumul_broadcast", "+ broadcast (skew)"),
            ("cumul_shuffle", "+ 16 partitions de shuffle"), ("cumul_compression", "+ compression zstd"),
            ("optimise", "Version optimisée (+ AQE)")]


def n(x, d=1):
    return "-" if x is None else f"{x:,.{d}f}".replace(",", " ").replace(".", ",")


def milliers(x):
    return f"{x:,}".replace(",", " ")


def gain(valeur, reference):
    """« −45 % (x1,8) » : variation de durée et facteur d'accélération."""
    if not reference or not valeur:
        return "-"
    variation = 100 * (valeur - reference) / reference
    return f"{variation:+.0f} % (x{n(reference / valeur)})".replace("-", "−")


def run_median(scenario):
    """Mesures détaillées de l'exécution médiane."""
    runs = sorted(scenario["runs"], key=lambda m: m["duree_s"])
    return runs[len(runs) // 2]


def ligne(cellules):
    return "| " + " | ".join(str(c) for c in cellules) + " |"


def tableau(titres, lignes, alignement=None):
    alignement = alignement or ["---"] * len(titres)
    return "\n".join([ligne(titres), "|" + "|".join(alignement) + "|"] + [ligne(c) for c in lignes])


def identique(scenario):
    return "oui" if all(m.get("identique") for m in scenario["runs"]) else "**NON**"


def plage(v):
    return f"{n(v['min_s'])} à {n(v['max_s'])}"


def tache_max(m):
    """« 0,8 / 0,01 » : tâche la plus longue et tâche médiane du stage principal, en secondes."""
    if m.get("tache_max_s") is None:
        return "-"
    return f"{n(m['tache_max_s'], 2)} / {n(m['tache_mediane_s'], 2)}"


def taille_hdfs(res, disposition):
    jeu = res.get("jeu", {}).get("csv" if disposition.startswith("csv") else disposition)
    return n(jeu["taille_mo"]) if jeu else "-"


def partie_jeu(res):
    meta = res.get("meta", {})
    if not res.get("jeu"):
        return ""
    entete = (f"Jeu {meta.get('source', '?')} : {milliers(meta.get('lignes', 0))} commandes sur {meta.get('mois', '?')} mois, "
              f"produit chaud {meta.get('produit_chaud', {}).get('id', '?')} "
              f"({100 * meta.get('produit_chaud', {}).get('part', 0):.0f} % des commandes avant la queue), "
              f"graine {meta.get('graine', '?')}. Cluster : {meta.get('executeurs', '?')} exécuteurs de "
              f"{meta.get('coeurs_executeur', '?')} cœur et {meta.get('memoire_executeur', '?')}. "
              f"Mesuré le {meta.get('date', '?')}.")
    lignes = [(nom, v["description"], n(v["taille_mo"]), v["fichiers"], n(v["ecriture_s"]))
              for nom, v in res["jeu"].items()]
    return entete + "\n\n" + tableau(["Disposition", "Contenu", "Taille (Mo)", "Fichiers", "Écriture (s)"], lignes,
                                     ["---", "---", "---:", "---:", "---:"])


def partie_diagnostic(res):
    if not res.get("diagnostic"):
        return ""
    lignes = []
    for cle, d in res["diagnostic"].items():
        if cle == "duree_s":
            continue
        lignes.append((cle, n(d["ratio_par_cle"], 0), n(d["mediane_partition"], 0), n(d["plus_grosse_partition_avant"], 0),
                       n(d["ratio_partitions_avant"]), n(d["facteur_salage"], 0), n(d["plus_grosse_partition_apres_salage"], 0),
                       n(d["ratio_partitions_apres_salage"])))
    d = res["diagnostic"]["200"]
    entete = (f"{milliers(d['lignes'])} lignes entrent dans la jointure, {d['cles']} produits. Produit le plus fréquent : "
              f"{d['cle_max']}, {100 * d['part_cle_max']:.1f} % des lignes ; médiane par produit : {n(d['mediane_par_cle'], 0)} lignes. "
              f"Clés chaudes (plus de 10 x la médiane) : {', '.join(d['cles_chaudes'])}. "
              f"Durée du diagnostic : {n(res['diagnostic'].get('duree_s'))} s.")
    return entete + "\n\n" + tableau(
        ["Partitions de shuffle", "Ratio max/médiane par clé", "Lignes, partition médiane", "Lignes, plus grosse partition",
         "Ratio max/médiane par partition", "Facteur de salage", "Plus grosse partition après salage", "Ratio après salage"],
        lignes, ["---", "---:", "---:", "---:", "---:", "---:", "---:", "---:"])


def partie_leviers(res):
    s = res["scenarios"]
    lignes = []
    for nom, v in s.items():
        if v["serie"] != "seul" or v["levier"] == "shuffle":
            continue
        ref = s.get(REFERENCE.get(v["levier"], "naif"))
        m = run_median(v)
        lignes.append((TITRES.get(v["levier"], v["levier"]), f"`{nom}`", v["description"], n(v["mediane_s"]), plage(v),
                       gain(v["mediane_s"], ref["mediane_s"]) if ref and nom != "naif" else "-",
                       n(m.get("entree_mo")), taille_hdfs(res, v["disposition"]), n(m.get("shuffle_ecrit_mo")),
                       tache_max(m), identique(v)))
    return tableau(["Levier", "Scénario", "Description", "Médiane (s)", "Min à max (s)", "Durée contre la référence du levier",
                    "Lu (Mo)", "Stocké (Mo)", "Shuffle écrit (Mo)", "Tâche max / médiane (s)", "Même résultat"], lignes,
                   ["---", "---", "---", "---:", "---:", "---:", "---:", "---:", "---:", "---:", "---"])


def partie_retraits(res):
    """Ce que chaque levier apporte à la version optimisée : on le retire et on mesure ce qui se perd."""
    s = res["scenarios"]
    optimise = s.get("optimise")
    retraits = [(nom, v) for nom, v in s.items() if v["serie"] == "retrait"]
    if not optimise or not retraits:
        return ""
    retraits.sort(key=lambda nv: -nv[1]["mediane_s"])
    lignes = [(i + 1, TITRES.get(v["levier"], v["levier"]), f"`{nom}`", v["description"], n(v["mediane_s"]), plage(v),
               gain(optimise["mediane_s"], v["mediane_s"]), n(run_median(v).get("entree_mo")), identique(v))
              for i, (nom, v) in enumerate(retraits)]
    return (f"Version optimisée : {n(optimise['mediane_s'])} s ({plage(optimise)}). "
            "La colonne de variation se lit « ce que le levier fait gagner à la version optimisée ».\n\n"
            + tableau(["Rang", "Levier retiré", "Scénario", "Description", "Médiane (s)", "Min à max (s)",
                       "Durée de l'optimisée contre cette version", "Lu (Mo)", "Même résultat"], lignes,
                      ["---:", "---", "---", "---", "---:", "---:", "---:", "---:", "---"]))


def partie_cumul(res):
    s = res["scenarios"]
    lignes, precedent, naif = [], None, s.get("naif", {}).get("mediane_s")
    for nom, titre in PARCOURS:
        if nom not in s:
            continue
        v = s[nom]
        lignes.append((titre, f"`{nom}`", n(v["mediane_s"]), plage(v),
                       "-" if precedent is None else gain(v["mediane_s"], precedent),
                       "-" if nom == "naif" else gain(v["mediane_s"], naif), n(run_median(v).get("entree_mo")),
                       taille_hdfs(res, v["disposition"]), identique(v)))
        precedent = v["mediane_s"]
    if len(lignes) < 2:      # mesure partielle (ex. --seulement) : pas de parcours à montrer
        return ""
    return tableau(["Étape", "Scénario", "Médiane (s)", "Min à max (s)", "Durée contre l'étape précédente", "Durée contre la version naïve", "Lu (Mo)",
                    "Stocké (Mo)", "Même résultat"], lignes, ["---", "---", "---:", "---:", "---:", "---:", "---:", "---:", "---"])


def partie_shuffle(res):
    s = res["scenarios"]
    noms = [nom for nom in s if s[nom]["serie"] == "seul" and s[nom]["levier"] == "shuffle"]   # même base : Parquet, sort-merge
    if not noms:
        return ""
    meilleur = min(noms, key=lambda nom: s[nom]["mediane_s"])
    lignes = [(s[nom]["description"] + (" **← plus rapide**" if nom == meilleur else ""), n(s[nom]["mediane_s"]), plage(s[nom]),
               n(run_median(s[nom]).get("taches"), 0), n(run_median(s[nom]).get("shuffle_ecrit_mo")),
               tache_max(run_median(s[nom])))
              for nom in noms]
    return tableau(["Réglage", "Médiane (s)", "Min à max (s)", "Tâches", "Shuffle écrit (Mo)", "Tâche max / médiane (s)"], lignes,
                   ["---", "---:", "---:", "---:", "---:", "---:"])


def partie_cache(res):
    s = res["scenarios"]
    noms = [nom for nom in s if s[nom]["serie"] == "cache"]
    if not noms:
        return ""
    lignes = []
    for nom in noms:
        v = s[nom]
        sans = s.get(nom.replace("_oui_", "_non_"))
        m = run_median(v)
        lignes.append((v["description"], n(v["mediane_s"]), plage(v), n(m.get("lignes_lues"), 0), n(m.get("entree_mo")),
                       n(m.get("debord_disque_mo")), gain(v["mediane_s"], sans["mediane_s"]) if sans and "_oui_" in nom else "-",
                       identique(v)))
    return tableau(["Scénario", "Médiane (s)", "Min à max (s)", "Lignes lues", "Lu (Mo)", "Débord disque (Mo)",
                    "Durée avec cache contre sans cache", "Même résultat"], lignes, ["---", "---:", "---:", "---:", "---:", "---:", "---:", "---"])


def partie_lecture(res):
    if not res.get("lecture"):
        return ""
    lignes = [(nom, v["dossier"], n(v["mediane_s"], 2), plage(v), n(run_median(v).get("entree_mo")),
               n(run_median(v).get("taches"), 0)) for nom, v in res["lecture"].items()]
    return tableau(["Stockage", "Dossier", "Médiane (s)", "Min à max (s)", "Lu (Mo)", "Tâches"], lignes,
                   ["---", "---", "---:", "---:", "---:", "---:"])


def generer(res):
    parties = [("Jeu de mesure", partie_jeu(res)), ("Diagnostic du skew", partie_diagnostic(res)),
               ("Chaque levier contre sa référence", partie_leviers(res)),
               ("Ce que chaque levier apporte à la version optimisée", partie_retraits(res)),
               ("Parcours cumulé, de la version naïve à la version optimisée", partie_cumul(res)),
               ("Partitions de shuffle", partie_shuffle(res)), ("Cache", partie_cache(res)),
               ("Lecture selon le mode de stockage HDFS", partie_lecture(res))]
    return ("# Tableau de benchmark du lot 7\n\nGénéré par `python3 -m src.performance.rapport` à partir de `resultats.json` "
            "(médiane de plusieurs exécutions, voir la colonne « min à max »).\n\n"
            "Les variations de durée se lisent « −45 % (x1,8) » : 45 % plus court, 1,8 fois plus rapide ; « + » : plus lent.\n\n"
            + "\n\n".join(f"## {titre}\n\n{texte}" for titre, texte in parties if texte) + "\n")


def ecrire(res, p, dossier):
    texte = generer(res)
    with open(os.path.join(dossier, "benchmark.md"), "w", encoding="utf-8") as f:
        f.write(texte)
    print(texte)


def main():
    """Usage : python3 -m src.performance.rapport [--resultats dossier] (pas besoin de Spark)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--resultats", help="remplace performance.resultats")
    args, _ = parser.parse_known_args()
    conf = charger_config()
    dossier = args.resultats or conf["performance"]["resultats"]
    with open(os.path.join(dossier, "resultats.json"), encoding="utf-8") as f:
        ecrire(json.load(f), conf["performance"], dossier)


if __name__ == "__main__":
    main()
