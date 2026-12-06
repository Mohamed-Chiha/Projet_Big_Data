"""Table d'audit des exécutions : une ligne par étape (table traitée) de chaque exécution d'un job.

    with Suivi(spark, conf, "silver", "J1", journal) as suivi:
        with suivi.etape("commandes", bloquante=False) as e:
            c = traiter_commandes(...)
            e.compter(lues=c["total"], ecrites=c["propres"], rejetees=c["rejets"], doublons=c["doublons"])
            if c["total"] != c["propres"] + c["rejets"] + c["doublons"]:
                e.ecart("total différent de propres + rejets + doublons")

Statut d'une étape : OK, ECART (le job a fini mais un contrôle a échoué), ERREUR (exception,
message = l'exception) ou ARRET (Ctrl+C). Une étape en ERREUR arrête le job, sauf
« bloquante=False » : le job passe alors à l'étape suivante.
Les lignes sont écrites en une fois à la sortie du bloc « with Suivi », même après une erreur :
un fichier Parquet par exécution, pas un par étape. Lecture : scripts/consulter_audit.py.
"""
import logging
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone

from src.common.config import chemin
from src.common.journal import fichier_journal

SCHEMA = ("app_id string, environnement string, job string, etape string, jour string, "
          "debut timestamp, fin timestamp, duree_s double, statut string, "
          "lignes_lues long, lignes_ecrites long, lignes_rejetees long, lignes_doublons long, "
          "message string, journal string")
COLONNES = [c.split()[0] for c in SCHEMA.split(", ")]
OK, ECART, ERREUR, ARRET = "OK", "ECART", "ERREUR", "ARRET"
ETAPE_JOB = "(job)"     # erreur survenue hors de toute étape


@dataclass
class Etape:
    nom: str
    statut: str = OK
    lues: int = None
    ecrites: int = None
    rejetees: int = None
    doublons: int = None
    message: str = None

    def compter(self, lues=None, ecrites=None, rejetees=None, doublons=None):
        """Comptes de lignes de l'étape ; None = sans objet (ex. pas de doublons en bronze)."""
        for nom, valeur in (("lues", lues), ("ecrites", ecrites),
                            ("rejetees", rejetees), ("doublons", doublons)):
            if valeur is not None:
                setattr(self, nom, int(valeur))

    def ecart(self, message):
        self.statut, self.message = ECART, message

    def resume(self):
        noms = (("lues", "lues"), ("ecrites", "écrites"), ("rejetees", "rejetées"), ("doublons", "doublons"))
        return ", ".join(f"{libelle} {getattr(self, n)}" for n, libelle in noms if getattr(self, n) is not None)


class Suivi:
    def __init__(self, spark, conf, job, jour, journal=None):
        self.spark, self.conf, self.job, self.jour = spark, conf, job, jour
        self.journal = journal or logging.getLogger(f"pipeline.{job}")
        self.lignes = []
        self._t0 = None

    @property
    def echecs(self):
        """Étapes en écart ou en erreur (un arrêt volontaire n'est pas un échec)."""
        return [l["etape"] for l in self.lignes if l["statut"] in (ECART, ERREUR)]

    @contextmanager
    def etape(self, nom, bloquante=True):
        e = Etape(nom)
        debut, t0 = datetime.now(timezone.utc), time.monotonic()
        self.journal.info("%s : début", nom)
        try:
            yield e
        except Exception as exc:                           # noqa: BLE001 — tracée dans l'audit
            e.statut, e.message = ERREUR, f"{type(exc).__name__}: {exc}"[:1000]
            self.journal.exception("%s : ERREUR", nom)
            if bloquante:
                raise
        except BaseException as exc:                       # Ctrl+C, SystemExit
            e.statut, e.message = ARRET, type(exc).__name__
            raise
        finally:
            self._ajouter(e, debut, time.monotonic() - t0)

    def _ajouter(self, e, debut, duree):
        self.lignes.append({
            "app_id": self.spark.sparkContext.applicationId,
            "environnement": self.conf.get("environnement"),
            "job": self.job, "etape": e.nom, "jour": self.jour,
            "debut": debut, "fin": datetime.now(timezone.utc), "duree_s": round(duree, 3),
            "statut": e.statut, "lignes_lues": e.lues, "lignes_ecrites": e.ecrites,
            "lignes_rejetees": e.rejetees, "lignes_doublons": e.doublons,
            "message": e.message, "journal": fichier_journal(),
        })
        niveau = logging.INFO if e.statut == OK else logging.WARNING
        self.journal.log(niveau, "%s : %s en %.1f s%s%s", e.nom, e.statut, duree,
                         f" ({e.resume()})" if e.resume() else "",
                         f" ; {e.message}" if e.message and e.statut != ERREUR else "")

    def __enter__(self):
        self._t0 = time.monotonic()
        self.journal.info("début du job %s, jour %s, environnement %s (application %s)",
                          self.job, self.jour, self.conf.get("environnement"),
                          self.spark.sparkContext.applicationId)
        return self

    def __exit__(self, type_exc, exc, tb):
        deja_tracee = any(l["statut"] in (ERREUR, ARRET) for l in self.lignes)
        if type_exc is not None and not deja_tracee:
            e = Etape(ETAPE_JOB)
            if issubclass(type_exc, Exception):
                e.statut, e.message = ERREUR, f"{type_exc.__name__}: {exc}"[:1000]
                self.journal.error("erreur hors étape : %s", e.message)
            else:
                e.statut, e.message = ARRET, type_exc.__name__
            self._ajouter(e, datetime.now(timezone.utc), 0.0)
        try:
            self.ecrire()
        except Exception:                                  # noqa: BLE001 — ne masque pas l'erreur du job
            self.journal.exception("écriture de la table d'audit impossible")
        self.journal.info("fin du job %s en %.1f s : %d étape(s), en échec : %s", self.job,
                          time.monotonic() - self._t0, len(self.lignes), self.echecs or "aucune")
        return False

    def ecrire(self):
        if not self.lignes:
            return
        lignes = [tuple(l[c] for c in COLONNES) for l in self.lignes]
        (self.spark.createDataFrame(lignes, SCHEMA)
             .coalesce(1).write.mode("append").parquet(chemin(self.conf, "audit")))
        self.journal.info("audit : %d ligne(s) ajoutée(s) dans %s", len(lignes), chemin(self.conf, "audit"))
