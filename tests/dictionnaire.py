"""Lecture du dictionnaire de données (docs/DICTIONNAIRE_DONNEES.md) pour le comparer aux tables produites.

Utilisé par tests/test_pipeline_local.py (tables batch) et tests/test_streaming.py (tables du flux) :
une colonne ajoutée, renommée ou retypée sans mise à jour du dictionnaire fait échouer la CI.

Format attendu dans le dictionnaire, pour chaque table :
    ### `/silver/commandes`
    Colonnes héritées : toutes celles de [`/bronze/commandes`](#bronzecommandes) ...   (facultatif)
    | Colonne | Type | Description |
    | `order_id` | `string` | ... |
"""
import re
from pathlib import Path

DICTIONNAIRE = Path(__file__).resolve().parents[1] / "docs" / "DICTIONNAIRE_DONNEES.md"

TITRE = re.compile(r"^###\s+`(/[a-z0-9_/]+)`\s*$")
HERITAGE = re.compile(r"^Colonnes héritées\s*:.*?`(/[a-z0-9_/]+)`")
COLONNE = re.compile(r"^\|\s*`([^`]+)`\s*\|\s*`([^`]+)`\s*\|")


def tables_documentees(texte=None):
    """{table: {colonne: type}}, colonnes héritées comprises."""
    texte = DICTIONNAIRE.read_text(encoding="utf-8") if texte is None else texte
    tables, heritage, courante = {}, {}, None
    for ligne in texte.splitlines():
        if ligne.startswith("#"):
            titre = TITRE.match(ligne)
            courante = titre.group(1) if titre else None
            if courante:
                tables[courante] = {}
        elif courante:
            if m := HERITAGE.match(ligne):
                heritage[courante] = m.group(1)
            elif m := COLONNE.match(ligne):
                tables[courante][m.group(1)] = m.group(2)
    for table, parent in heritage.items():
        tables[table] = {**tables[parent], **tables[table]}
    return tables


def schema(df):
    """{colonne: type} tel que Spark le lit (même écriture que le dictionnaire : bigint, decimal(12,2)…)."""
    return {f.name: f.dataType.simpleString() for f in df.schema.fields}


def schemas_du_lac(spark, racine, zones):
    """Schéma de chaque table d'un lac local : {"/silver/commandes": {colonne: type}}."""
    tables = {}
    for zone in zones:
        for dossier in sorted((Path(racine) / zone).iterdir()):
            if dossier.is_dir():
                tables[f"/{zone}/{dossier.name}"] = schema(spark.read.parquet("file://" + str(dossier)))
    return tables


def ecarts(produites, documentees):
    """Différences lisibles entre les tables produites et le dictionnaire ; [] si tout est à jour."""
    out = []
    for table, colonnes in sorted(produites.items()):
        doc = documentees.get(table)
        if doc is None:
            out.append(f"{table} : table absente du dictionnaire")
            continue
        for colonne, type_ in colonnes.items():
            if colonne not in doc:
                out.append(f"{table}.{colonne} ({type_}) : colonne absente du dictionnaire")
            elif doc[colonne] != type_:
                out.append(f"{table}.{colonne} : type {type_}, le dictionnaire indique {doc[colonne]}")
        for colonne in sorted(doc.keys() - colonnes.keys()):
            out.append(f"{table}.{colonne} : décrite dans le dictionnaire, absente de la table")
    return out
