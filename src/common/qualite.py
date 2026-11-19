"""Contrôles qualité en un seul passage, rejets avec motif, déduplication, comptages."""
from pyspark.sql import Window, functions as F
from pyspark.sql.utils import AnalysisException


def colonne_brut(df):
    """Toutes les colonnes d'origine regroupées dans une structure « brut ».
    Elle accompagne chaque ligne pour pouvoir écrire un rejet tel qu'il a été reçu."""
    return F.struct(*[F.col(f"`{c}`") for c in df.columns]).alias("brut")


def appliquer_regles(df, regles):
    """regles = liste de (motif, condition de rejet).

    Toutes les règles sont évaluées dans UNE seule projection : Spark lit les données
    une fois et calcule, pour chaque ligne, la liste de ses motifs de rejet.
    Une condition nulle (valeur manquante) ne déclenche pas la règle : chaque règle
    doit donc tester le null explicitement si nécessaire."""
    motifs = F.array_compact(F.array(*[F.when(cond, F.lit(nom)) for nom, cond in regles]))
    return df.withColumn("motifs_rejet", motifs)


def separer(df_avec_motifs):
    """Renvoie (valides, rejets)."""
    valides = df_avec_motifs.filter(F.size("motifs_rejet") == 0)
    rejets = df_avec_motifs.filter(F.size("motifs_rejet") > 0)
    return valides, rejets


def premier_par_cle(df, cles, ordre):
    """Garde la première ligne de chaque clé selon « ordre ». Renvoie (gardées, doublons)."""
    w = Window.partitionBy(*cles).orderBy(*ordre)
    r = df.withColumn("_rang", F.row_number().over(w))
    return r.filter(F.col("_rang") == 1).drop("_rang"), r.filter(F.col("_rang") > 1).drop("_rang")


def vers_rejets(df):
    """Format de la table de rejets : valeurs brutes + motif(s) séparés par « | »."""
    return df.select("brut.*",
                     F.concat_ws("|", "motifs_rejet").alias("motif_rejet"),
                     F.current_timestamp().alias("rejete_le"))


def vers_doublons(df):
    return df.select("brut.*",
                     F.lit("doublon").alias("motif_rejet"),
                     F.current_timestamp().alias("rejete_le"))


def compter(spark, chemin_table, filtre=None):
    """Compte les lignes réellement écrites. Table absente ou vide -> 0."""
    try:
        df = spark.read.parquet(chemin_table)
    except AnalysisException:
        return 0
    return (df.filter(filtre) if filtre is not None else df).count()