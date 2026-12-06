"""Configuration : fichier commun + fichier de l'environnement (local ou cluster).

    conf = charger_config()                 # PIPELINE_ENV, sinon « cluster »
    conf = charger_config("local")
    chemin(conf, "silver", "produits")      # hdfs://namenode:8020/silver/produits
                                            # ou file:///.../data/silver/produits en local

config/pipeline.yaml porte ce qui ne dépend pas de la machine (zones, livraisons, règles métier) ;
config/<env>.yaml ajoute ou remplace ce qui en dépend (stockage, master Spark, journaux).

Variables d'environnement, toutes facultatives :
    PIPELINE_ENV         local | cluster      choisit config/<env>.yaml (cluster par défaut)
    PIPELINE_STOCKAGE    racine des zones     remplace « stockage » sans toucher aux fichiers (tests, CI, démo)
    PIPELINE_CONFIG_DIR  dossier des fichiers par défaut ./config, sinon /workspace/config
"""
import copy
import os
from pathlib import Path

import yaml

ENV_DEFAUT = "cluster"
FICHIER_COMMUN = "pipeline.yaml"
CLES_OBLIGATOIRES = ("environnement", "stockage", "chemins", "spark", "journal")


def dossier_config(dossier=None):
    """Dossier des fichiers de configuration. Sans indication : ./config (racine du projet),
    sinon /workspace/config (conteneur client, quand le job n'est pas lancé depuis /workspace)."""
    explicite = dossier or os.environ.get("PIPELINE_CONFIG_DIR")
    candidats = [Path(explicite)] if explicite else [Path.cwd() / "config", Path("/workspace/config")]
    for d in candidats:
        if (d / FICHIER_COMMUN).is_file():
            return d
    raise FileNotFoundError(f"{FICHIER_COMMUN} introuvable dans {[str(d) for d in candidats]} : "
                            "lancer depuis la racine du projet ou définir PIPELINE_CONFIG_DIR")


def environnements(dossier=None):
    """Environnements disponibles : un fichier config/<env>.yaml chacun."""
    return sorted(p.stem for p in dossier_config(dossier).glob("*.yaml") if p.name != FICHIER_COMMUN)


def lire_yaml(fichier):
    with open(fichier, encoding="utf-8") as f:
        contenu = yaml.safe_load(f) or {}
    if not isinstance(contenu, dict):
        raise ValueError(f"{fichier} : un dictionnaire YAML est attendu")
    return contenu


def fusionner(base, ajout):
    """Fusion récursive : deux dictionnaires sont fusionnés clé par clé ; toute autre valeur
    de « ajout » remplace celle de « base ». Aucun des deux n'est modifié."""
    resultat = copy.deepcopy(base)
    for cle, valeur in (ajout or {}).items():
        if isinstance(valeur, dict) and isinstance(resultat.get(cle), dict):
            resultat[cle] = fusionner(resultat[cle], valeur)
        else:
            resultat[cle] = copy.deepcopy(valeur)
    return resultat


def normaliser_stockage(stockage):
    """Une URI (hdfs://, file://) est gardée ; un chemin local devient une URI file:// absolue.
    Le préfixe file:// est obligatoire dans le conteneur client : sans lui, Spark chercherait
    le chemin dans HDFS (fs.defaultFS de core-site.xml)."""
    stockage = str(stockage).strip()
    if "://" in stockage:
        return stockage.rstrip("/")
    return Path(stockage).expanduser().resolve().as_uri()


def charger_config(env=None, dossier=None):
    d = dossier_config(dossier)
    env = env or os.environ.get("PIPELINE_ENV") or ENV_DEFAUT
    fichier_env = d / f"{env}.yaml"
    if not fichier_env.is_file():
        raise ValueError(f"Environnement inconnu « {env} » : choisir parmi {environnements(d)}")
    conf = fusionner(lire_yaml(d / FICHIER_COMMUN), lire_yaml(fichier_env))
    if os.environ.get("PIPELINE_STOCKAGE"):
        conf["stockage"] = os.environ["PIPELINE_STOCKAGE"]
    manquantes = [c for c in CLES_OBLIGATOIRES if c not in conf]
    if manquantes:
        raise ValueError(f"Configuration « {env} » incomplète, clés absentes : {manquantes}")
    conf["stockage"] = normaliser_stockage(conf["stockage"])
    return conf


def chemin(conf, zone, table=""):
    """chemin(conf, "silver", "produits") -> <stockage>/silver/produits"""
    if zone not in conf["chemins"]:
        raise KeyError(f"Zone inconnue « {zone} » : zones définies {sorted(conf['chemins'])}")
    base = f"{conf['stockage']}{conf['chemins'][zone]}"
    return f"{base}/{table}" if table else base
