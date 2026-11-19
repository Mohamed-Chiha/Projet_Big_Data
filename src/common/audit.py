"""Table d'audit : une ligne par table traitée et par exécution."""
from datetime import datetime

from src.common.config import chemin

SCHEMA = ("app_id string, job string, jour string, debut timestamp, fin timestamp, "
          "statut string, n_total long, n_propres long, n_rejets long, n_doublons long")


def ecrire_audit(spark, conf, job, jour, debut, statut, comptes):
    ligne = (spark.sparkContext.applicationId, job, jour, debut, datetime.now(), statut,
             comptes.get("total"), comptes.get("propres"),
             comptes.get("rejets"), comptes.get("doublons"))
    (spark.createDataFrame([ligne], SCHEMA)
          .write.mode("append").parquet(chemin(conf, "audit")))