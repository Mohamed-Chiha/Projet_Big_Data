"""Journal des jobs : chaque message va à l'écran et dans un fichier par exécution.

    journal = creer_journal("silver", conf)          # logs/silver_20261206-204512.log
    journal.info("commandes : %s lignes lues", n)

    2026-12-06 20:45:12 INFO    silver | commandes : 101200 lignes lues

Heure de Paris (clé « fuseau » de la configuration), quel que soit le fuseau de la machine :
le conteneur client est en UTC. Les messages du pipeline vont sur la sortie standard, ceux de
Spark restent sur la sortie d'erreur : « 2>/dev/null » masque Spark sans masquer le journal.
Les modules sans accès au journal du job écrivent dans logging.getLogger("pipeline.<nom>") :
même format, même fichier.
"""
import logging
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

RACINE = "pipeline"
FORMAT = "%(asctime)s %(levelname)-7s %(job)s | %(message)s"
FORMAT_DATE = "%Y-%m-%d %H:%M:%S"


class FormatJournal(logging.Formatter):
    def __init__(self, fuseau="Europe/Paris"):
        super().__init__(FORMAT)
        try:
            self.fuseau = ZoneInfo(fuseau)
        except Exception:                                  # noqa: BLE001 — base des fuseaux absente
            self.fuseau = None                             # heure de la machine

    def formatTime(self, record, datefmt=None):
        return datetime.fromtimestamp(record.created, self.fuseau).strftime(FORMAT_DATE)

    def format(self, record):
        record.job = record.name.removeprefix(RACINE + ".")
        return super().format(record)


def creer_journal(job, conf, horodatage=None):
    """Configure le journal du job et le renvoie. Un nouvel appel remplace la configuration
    précédente (jobs enchaînés dans un même processus, tests) : pas de message en double."""
    racine = logging.getLogger(RACINE)
    for h in list(racine.handlers):
        racine.removeHandler(h)
        h.close()
    reglages = conf.get("journal", {})
    racine.setLevel(reglages.get("niveau", "INFO"))
    racine.propagate = False
    fmt = FormatJournal(conf.get("fuseau", "Europe/Paris"))
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    racine.addHandler(console)

    journal = racine.getChild(job)
    try:
        dossier = Path(reglages.get("dossier", "logs"))
        dossier.mkdir(parents=True, exist_ok=True)
        horodatage = horodatage or datetime.now(fmt.fuseau).strftime("%Y%m%d-%H%M%S")
        fichier = logging.FileHandler(dossier / f"{job}_{horodatage}.log", encoding="utf-8")
        fichier.setFormatter(fmt)
        racine.addHandler(fichier)
    except OSError as e:
        # Un journal impossible à écrire ne doit pas empêcher le traitement des données
        journal.warning("fichier de journal impossible (%s) : messages à l'écran seulement", e)
    return journal


def fichier_journal():
    """Chemin du fichier de journal en cours, ou None (référencé dans la table d'audit)."""
    for h in logging.getLogger(RACINE).handlers:
        if isinstance(h, logging.FileHandler):
            return h.baseFilename
    return None
