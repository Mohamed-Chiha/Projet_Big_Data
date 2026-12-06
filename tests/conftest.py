import logging

import pytest

from src.common.config import charger_config
from src.common.journal import RACINE
from src.common.spark import creer_session


@pytest.fixture(scope="session")
def conf_locale():
    """Configuration de l'environnement local (config/local.yaml), réduite à 2 cœurs et 2 partitions.
    Les tests passent par le même code que les jobs : charger_config puis creer_session."""
    conf = charger_config("local")
    conf["spark"].update(master="local[2]", shuffle_partitions=2)
    return conf


@pytest.fixture(scope="session")
def spark(conf_locale):
    # master local : prioritaire sur spark-defaults.conf (yarn) du conteneur client ;
    # config/local.yaml coupe l'interface web et le History Server
    session = creer_session("tests", conf_locale)
    yield session
    session.stop()


@pytest.fixture(autouse=True)
def journal_isole():
    """Après chaque test, le journal du pipeline est remis à zéro : un test ne doit pas écrire
    dans le fichier ou la sortie (capturée puis fermée) d'un autre."""
    yield
    racine = logging.getLogger(RACINE)
    for h in list(racine.handlers):
        racine.removeHandler(h)
        h.close()


@pytest.fixture
def ecrire(tmp_path):
    """Cree un dossier de fichiers bruts : ecrire("commandes", {"part-1.csv": "..."})."""
    def _ecrire(dossier, fichiers):
        d = tmp_path / dossier
        d.mkdir()
        for nom, contenu in fichiers.items():
            (d / nom).write_text(contenu, encoding="utf-8")
        # « file:// » obligatoire : dans le conteneur client, un chemin sans préfixe
        # est cherché dans HDFS (fs.defaultFS de core-site.xml), pas sur le disque local
        return "file://" + str(d)
    return _ecrire


@pytest.fixture
def df_texte(spark):
    """Cree un DataFrame dont toutes les colonnes sont du texte, comme le bronze."""
    def _creer(colonnes, lignes):
        schema = ", ".join(f"`{c}` string" for c in colonnes)
        return spark.createDataFrame(lignes, schema)
    return _creer