"""SparkSession locale partagée par tous les tests.

Les tests tournent en local (local[2]) : ce sont des tests unitaires sur de petits jeux.
Les traitements réels, eux, tournent sur YARN.
"""
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder
               .master("local[2]")                       # prioritaire sur spark-defaults.conf (yarn)
               .appName("tests")
               .config("spark.sql.session.timeZone", "Europe/Paris")
               .config("spark.sql.shuffle.partitions", 2)
               .config("spark.eventLog.enabled", "false")  # ne pas remplir le History Server
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    yield session
    session.stop()


@pytest.fixture
def ecrire(tmp_path):
    """Crée un dossier de fichiers bruts : ecrire("commandes", {"part-1.csv": "..."})."""
    def _ecrire(dossier, fichiers):
        d = tmp_path / dossier
        d.mkdir()
        for nom, contenu in fichiers.items():
            (d / nom).write_text(contenu, encoding="utf-8")
        # « file:// » obligatoire : dans le conteneur client, un chemin sans préfixe
        # est cherché dans HDFS (fs.defaultFS de core-site.xml), pas sur le disque local
        return "file://" + str(d)
    return _ecrire
