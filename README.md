# Projet Big Data GlobalTech

Cluster Hadoop et Spark. Les données passent par `/raw → /bronze → /silver → /gold` dans HDFS.

Prérequis : 16 Go de RAM, Docker, Git, et le kit v3 téléchargé sur Moodle.
Pas encore Docker ou Git ? Commencez par [Installation.md](Installation.md).

## Organisation : le relais

Il n'y a pas de serveur partagé. Chaque membre reconstruit toute la plateforme **sur sa propre machine**, à partir de Git et du kit. C'est notre test de reproductibilité.

| Ordre | Qui | Lots | Ce qu'il relance avant de commencer |
|---|---|---|---|
| 1 | Mohamed | 0, 1, 2 | — |
| 2 | Damien | 3, 4 | étapes 1 à 5 (cluster, HDFS, bronze, tests) |
| 3 | 3e membre | 5, 6, 7 | étapes 1 à 7 (jusqu'au gold) |
| 4 | 4e membre | 8, 9 | toutes les étapes |

La règle :
- Chacun termine sa partie, ouvre une pull request et la fait relire par le suivant.
- Une fois la PR fusionnée, le suivant fait `git pull` et relance **toutes** les étapes ci-dessous.
- Si une étape échoue chez le suivant, c'est un bug de reproductibilité. Le précédent le corrige.

Seules les données du kit (Moodle) et le sel de pseudonymisation (`~/.globaltech_sel`) ne sont pas dans Git. Le sel se transmet à la main, jamais dans le dépôt.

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
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_bronze.sh J1 2>/dev/null
```

Résultat attendu : 101 200 commandes, 592 produits, 5 127 clients, 50 000 lignes de logs.

Le contrôle « sans perte » s'affiche pour chaque table : `commandes : OK en … s (lues 101200, écrites 101200) ; dont 56 mal formées ; …`.
Chaque job (bronze, silver, gold, streaming) écrit aussi son journal dans `logs/` et une ligne par table dans la table d'audit (lot 8, étape 11).

**5. Tests**

```bash
docker exec client bash /workspace/scripts/lancer_tests.sh
```

**6. Silver** (lot 3, détails : [docs/GUIDE_LOT3_SILVER.md](docs/GUIDE_LOT3_SILVER.md))

```bash
docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT="$(cat ~/.globaltech_sel)" client bash /workspace/scripts/lancer_silver.sh J1
docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/scripts/verifier_silver.py
```

Chaque contrôle doit afficher `[OK]`.

**7. Gold** (lot 4, disponible une fois la branche `feat/lot4` fusionnée)

```bash
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_gold.sh
docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/scripts/verifier_gold.py
```

Chaque contrôle doit afficher `[OK]`.

**8. Streaming capteurs** (lot 5, détails : [docs/LOT5_STREAMING.md](docs/LOT5_STREAMING.md))

Si le cluster a été préparé avant ce lot, relancez `init_hdfs.sh` (étape 3) : il crée `/landing` et ouvre `/tmp`.

```bash
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/reinitialiser_streaming.sh
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/rejouer_capteurs.sh J1 --speed 100
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_streaming.sh --une-fois --fichiers-par-lot 6
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/verifier_streaming.sh
```

Chaque contrôle doit afficher `[OK]`. Démonstration de la reprise après panne : `scripts/prouver_reprise_streaming.sh`.

**9. MapReduce contre Spark** (lot 6, détails : [docs/LOT6_MAPREDUCE_SPARK.md](docs/LOT6_MAPREDUCE_SPARK.md))

```bash
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot6.sh J1
```

Doit finir par `[OK] CA par pays identique à MapReduce`, suivi du tableau des durées.

**10. Performance** (lot 7, détails et résultats : [docs/LOT7_PERFORMANCE.md](docs/LOT7_PERFORMANCE.md))

Ne dépend pas des étapes 3 à 9 : le benchmark génère son propre jeu sous `/tmp/bench7` (le vrai `/raw`, `/bronze`, `/silver`, `/gold` n'est pas touché).
Pendant la mesure, ne lancez rien d'autre sur le cluster : 4 cœurs seulement, une charge concurrente fausse les durées.

```bash
# Jeu de 20 M de commandes, puis les 39 scénarios (3 tours chacun) et le tableau docs/lot7/benchmark.md (environ 45 min)
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot7.sh tout
# Réplication 3 contre erasure coding (volume, fsck, lecture), puis tolérance aux pannes (depuis la machine hôte)
docker exec client bash /workspace/scripts/comparer_erasure_coding.sh
bash scripts/tester_panne_datanode_ec.sh
```

Le benchmark doit finir par `[OK] tous les scénarios rendent le même résultat que la version naïve`, la comparaison par `[OK] mesures écrites`.
Le test de panne écrit `docs/lot7/ec/panne.txt` : la réplication 3 reste lisible avec 1 puis 2 DataNodes arrêtés, XOR-2-1 seulement avec 1 ; les 3 DataNodes sont relancés à la fin.

**11. Industrialisation** (lot 8, détails : [docs/LOT8_INDUSTRIALISATION.md](docs/LOT8_INDUSTRIALISATION.md))

Si le cluster a été préparé avant ce lot : reconstruisez l'image et recréez les conteneurs, pour les adresses IP fixes et les réglages HDFS issus de la [fiche d'incident](docs/lot8/FICHE_INCIDENT_DATANODE.md) (`down` **sans** `-v` garde les données HDFS). Relancez ensuite `init_hdfs.sh`, qui crée `/audit`.

```bash
cd docker && docker compose build namenode && docker compose down && docker compose up -d --no-build --pull never && cd ..
docker exec client bash /workspace/scripts/init_hdfs.sh
```

```bash
# Le même script en local (Spark local, disque) puis sur le cluster (YARN, HDFS) : seule la configuration change
docker exec -e PIPELINE_ENV=local client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1 2>/dev/null
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1 2>/dev/null
# Table d'audit : dernières exécutions, détail par table, échecs, durées
docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py 2>/dev/null
# Panne d'un DataNode (depuis la machine hôte, 12 à 18 min) : preuves dans docs/lot8/panne/
bash scripts/simuler_panne_datanode.sh
```

L'exemple doit finir par `fin du job exemple … en échec : aucune`, en local comme sur le cluster.
La simulation de panne doit finir par un bilan « identique » à chaque phase ; analyse dans [la fiche d'incident](docs/lot8/FICHE_INCIDENT_DATANODE.md).

Chaque nouveau lot ajoute ici son étape, avec sa commande et son contrôle.

Colonnes et règles métier : [docs/kit_README.md](docs/kit_README.md).

## À savoir

- Arrêter : `docker compose stop`. Relancer : `docker compose start`.
- Ne jamais taper `docker compose down -v` : ça efface HDFS.
- Après la relance d'un DataNode, les trois comptes de blocs doivent être égaux : `docker exec client hdfs dfsadmin -report 2>/dev/null | grep "Num of Blocks"`. Sinon, `docker restart namenode` ([fiche d'incident](docs/lot8/FICHE_INCIDENT_DATANODE.md)).
