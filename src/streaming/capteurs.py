"""Flux capteurs : lecture des fichiers déposés par stream_replay.py, contrôles,
déduplication, alertes et agrégats par fenêtre.

Anomalies vues dans l'échantillon J1 (10 783 lignes) :
  - 27 lignes JSON coupées ;
  - 202 événements reçus deux fois (même event_id, même contenu), parfois dans deux fichiers ;
  - valeur nulle (52), en texte (22, ex. "58.14") ou à -999 (7) ;
  - retard jusqu'à 300 s entre event_time et l'arrivée du fichier.
"""
from pyspark.sql import functions as F

from src.common.normalisation import carte
from src.common.qualite import appliquer_regles, colonne_brut, separer

# value en texte : un nombre envoyé entre guillemets n'est pas perdu
SCHEMA = ("event_id string, sensor_id string, machine_id string, site string, country string, "
          "metric string, value string, unit string, event_time string, _corrupt_record string")
METRIQUES = ["temperature", "vibration", "pression"]
VALEUR_ABSENTE = -999.0

COLONNES_EVENEMENT = ["event_id", "sensor_id", "machine_id", "site", "country", "metric",
                      "value", "unit", "event_time", "arrivee", "retard_s"]


def lire(spark, source, fichiers_par_lot=None):
    lecteur = (spark.readStream.schema(SCHEMA)
               .option("mode", "PERMISSIVE")
               .option("columnNameOfCorruptRecord", "_corrupt_record"))
    if fichiers_par_lot:
        lecteur = lecteur.option("maxFilesPerTrigger", fichiers_par_lot)
    return lecteur.json(source).withColumn("fichier", F.input_file_name())


def normaliser(df):
    valeur = F.regexp_replace(F.trim("value"), ",", ".").cast("double")
    # capteurs_20260131T080005.jsonl : l'heure d'arrivée est dans le nom du fichier
    arrivee = F.to_timestamp(F.regexp_extract("fichier", r"capteurs_(\d{8}T\d{6})", 1),
                             "yyyyMMdd'T'HHmmss")
    event_time = F.to_timestamp("event_time")
    return df.select(
        colonne_brut(df),
        "_corrupt_record",
        "event_id", "sensor_id", "machine_id", "site", "country",
        F.lower(F.trim("metric")).alias("metric"),
        F.when(valeur != VALEUR_ABSENTE, valeur).alias("value"),
        "unit",
        event_time.alias("event_time"),
        arrivee.alias("arrivee"),
        (arrivee.cast("double") - event_time.cast("double")).alias("retard_s"),
    )


def regles():
    return [
        ("ligne_malformee", F.col("_corrupt_record").isNotNull()),
        ("event_id_manquant", F.col("event_id").isNull()),
        ("event_time_invalide", F.col("event_time").isNull()),
        ("machine_manquante", F.col("machine_id").isNull()),
        ("metrique_inconnue", F.col("metric").isNull() | ~F.col("metric").isin(METRIQUES)),
        ("valeur_absente", F.col("value").isNull()),
    ]


def preparer(df):
    """Renvoie (valides, rejets). Les valides ne sont pas encore dédupliqués."""
    return separer(appliquer_regles(normaliser(df), regles()))


def dedupliquer(valides, watermark):
    # event_time dans la clé : Spark peut purger l'état une fois le watermark dépassé
    return (valides.withWatermark("event_time", watermark)
            .dropDuplicates(["event_id", "event_time"]))


def alertes(evenements, seuils):
    seuil = carte(seuils)[F.col("metric")]
    return (evenements.filter(F.col("value") > seuil)
            .select("event_id", "machine_id", "site", "country", "metric", "value",
                    seuil.cast("double").alias("seuil"), "unit", "event_time", "arrivee"))


def agregats(evenements, fenetre, seuils):
    seuil = carte(seuils)[F.col("metric")]
    return (evenements
            .groupBy(F.window("event_time", fenetre).alias("fenetre"), "site", "machine_id", "metric")
            .agg(F.count("*").alias("nb_mesures"),
                 # en décimal : en double, l'arrondi changeait selon l'ordre des additions
                 F.round(F.avg(F.col("value").cast("decimal(12,3)")), 2).cast("double").alias("moyenne"),
                 F.min("value").alias("minimum"),
                 F.max("value").alias("maximum"),
                 F.sum((F.col("value") > seuil).cast("int")).alias("nb_depassements"))
            .select(F.col("fenetre.start").alias("debut"), F.col("fenetre.end").alias("fin"),
                    "site", "machine_id", "metric", "nb_mesures", "moyenne", "minimum",
                    "maximum", "nb_depassements"))
