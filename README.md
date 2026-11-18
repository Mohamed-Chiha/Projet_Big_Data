# Projet Big Data GlobalTech

Cluster Hadoop et Spark. Les données passent par `/raw → /bronze → /silver → /gold` dans HDFS.

Prérequis : 16 Go de RAM, Docker, Git, et le kit v3 téléchargé sur Moodle.
Pas encore Docker ou Git ? Commencez par [Installation.md](Installation.md).

## Démarrer

**1. Code et données** ([où mettre les données](data/README.md))

Téléchargez `Kit_BigData_Spark_Etudiants_v3.zip` sur Moodle, puis :

```bash
git clone git@github.com:Mohamed-Chiha/Projet_Big_Data.git
cd Projet_Big_Data

# Dézipper le kit dans ~/kit
# Linux : le zip est dans ~/Downloads
# Windows (WSL) : il est dans /mnt/c/Users/<votre_nom_windows>/Downloads
python3 -m zipfile -e ~/Downloads/Kit_BigData_Spark_Etudiants_v3.zip ~/kit

# Copier les données J1 dans le projet
mkdir -p data/raw && cp -r ~/kit/skeleton/data/echantillon/J1 data/raw/
ls data/raw/J1
```

Vous devez voir : `capteurs  clients  commandes  logs_web  produits`.

**2. Cluster** (le premier build prend environ 30 min ; en cas de problème : [GUIDE_CLUSTER.md](docker/GUIDE_CLUSTER.md))

```bash
cd docker
docker compose build namenode
docker compose up -d --no-build --pull never
```

**3. HDFS et données**

`init_hdfs.sh` crée les dossiers HDFS avec leurs droits et quotas ; `charger_donnees.sh` copie `data/raw/J1` dans `/raw/J1`.

```bash
docker exec client bash /workspace/scripts/init_hdfs.sh
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/charger_donnees.sh J1
```

**4. Bronze**

```bash
docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/src/bronze/ingestion.py --jour J1 2>/dev/null
```

Résultat attendu : 101 200 commandes, 592 produits, 5 127 clients, 50 000 lignes de logs.

Le contrôle « sans perte » s'affiche à la fin : `[OK] commandes : 101200 lignes attendues, 101200 en bronze (dont 56 mal formées)`.

**5. Tests**

```bash
docker exec client bash /workspace/scripts/lancer_tests.sh
```

Suite du projet : [docs/GUIDE_LOT3_SILVER.md](docs/GUIDE_LOT3_SILVER.md).

## Lot 3

- Branche : `feat/lot3-...`, code dans `src/silver/`
- Lire le bronze : `spark.read.parquet("hdfs://namenode:8020/bronze/commandes")`
- Colonnes et règles métier : [docs/kit_README.md](docs/kit_README.md)
- Lancer : `docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/src/silver/<script>.py`

## À savoir

- Arrêter : `docker compose stop`. Relancer : `docker compose start`.
- Ne jamais taper `docker compose down -v` : ça efface HDFS.
