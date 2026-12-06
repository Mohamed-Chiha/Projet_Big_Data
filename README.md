# GlobalTech : plateforme Big Data Hadoop et Spark

Prototype de plateforme de données pour GlobalTech Industries, groupe industriel qui pilote sa chaîne logistique avec des fichiers dispersés. La plateforme collecte les livraisons du système source, les nettoie, les historise et calcule des indicateurs métier ; elle traite en parallèle un flux d'événements de capteurs.

- **Stockage** : HDFS, 3 DataNodes, chaque bloc copié 3 fois.
- **Calcul** : Spark 3.5.1 sur YARN (Hadoop 3.3.6), en Python, sans UDF.
- **Données** : architecture en couches `bronze → silver → gold`, plus une zone de rejets. Commandes, produits, clients et logs web arrivent par livraisons (J1, J2, J3) ; les capteurs arrivent en flux, un fichier toutes les 5 s.
- **Exploitation** : configuration externe, journal et table d'audit pour chaque job, 215 tests pytest lancés par la CI sur chaque pull request.

```mermaid
flowchart LR
  kit["Livraisons J1, J2, J3<br>CSV et logs"] -->|charger_donnees.sh| raw[("/raw")]
  raw -->|job bronze| bronze[("/bronze<br>brut, sans perte")]
  bronze -->|job silver| silver[("/silver<br>typé, dédupliqué,<br>SCD2, pseudonymisé")]
  bronze -->|job silver| rejects[("/rejects<br>lignes écartées, avec motif")]
  silver -->|job gold| gold[("/gold<br>étoile et 8 indicateurs")]
  capteurs["Capteurs JSON<br>un fichier toutes les 5 s"] -->|rejouer_capteurs.sh| landing[("/landing")]
  landing -->|job streaming| silver
  landing -->|job streaming| gold
  landing -->|job streaming| rejects
```

Architecture détaillée, choix et mesures : [rapport technique](docs/RAPPORT_TECHNIQUE.md).

## Documentation

| Document | Pour qui, pour quoi |
|---|---|
| [Runbook d'exploitation](docs/RUNBOOK.md) | lancer chaque job, vérifier une exécution, réagir à un incident |
| [Dictionnaire de données](docs/DICTIONNAIRE_DONNEES.md) | chaque table et chaque colonne : type, description, règle de calcul |
| [Rapport technique](docs/RAPPORT_TECHNIQUE.md) | architecture, choix justifiés par des mesures, résultats, limites |
| [Fiche d'incident](docs/lot8/FICHE_INCIDENT_DATANODE.md) | panne d'un DataNode : symptôme, preuves, cause, correction, prévention |
| [Installation.md](Installation.md) | installer Docker et Git (Windows, macOS, Linux) |
| [docker/GUIDE_CLUSTER.md](docker/GUIDE_CLUSTER.md) | construction du cluster pas à pas, dépannage |
| Un document par lot | [silver](docs/GUIDE_LOT3_SILVER.md), [streaming](docs/LOT5_STREAMING.md), [MapReduce contre Spark](docs/LOT6_MAPREDUCE_SPARK.md), [performance](docs/LOT7_PERFORMANCE.md), [industrialisation](docs/LOT8_INDUSTRIALISATION.md) |
| [docs/kit_README.md](docs/kit_README.md) | fichiers bruts fournis par le kit et règles métier |

## Structure du dépôt

```
config/          pipeline.yaml (chemins, périodes, seuils), local.yaml et cluster.yaml (ce qui change selon l'environnement)
docker/          Dockerfile, docker-compose.yml (9 conteneurs), conf/ (réglages HDFS, YARN, Spark)
src/
  common/        configuration, session Spark, journal, table d'audit, normalisations, moteur de règles qualité
  bronze/        ingestion d'une livraison en Parquet, sans perte
  silver/        commandes, produits (SCD type 2), clients (pseudonymisés), logs web
  gold/          dimensions, table de faits, 8 indicateurs
  streaming/     flux capteurs : contrôles, déduplication, watermark, alertes, fenêtres
  mapreduce/     chiffre d'affaires par pays en Hadoop Streaming et en Spark (lot 6)
  performance/   benchmark naïf contre optimisé (lot 7)
  exemple.py     job minimal qui tourne en local et sur le cluster (lot 8)
scripts/         lancement des jobs (lancer_*.sh), vérifications (verifier_*.py), audit, simulations de panne
tests/           tests pytest par couche ; donnees/ : petite livraison de démonstration
tools/           stream_replay.py : dépôt des fichiers capteurs, un toutes les 5 s
docs/            documentation ; lot7/, lot8/, lot9/ : mesures et preuves brutes
data/            données du kit (non versionnées, voir data/README.md)
logs/            journaux des jobs (non versionnés)
```

## Démarrer

**Prérequis** : 16 Go de RAM, 20 Go de disque, Docker et Git ([Installation.md](Installation.md)), et le kit v3 téléchargé sur Moodle. Hors premier build, la plateforme est prête en une minute ([mesure](docs/lot9/relance_cluster.txt)).

**1. Code et données**

```bash
git clone git@github.com:Mohamed-Chiha/Projet_Big_Data.git
cd Projet_Big_Data
# Dézipper le kit (Linux : ~/Downloads ; Windows WSL : /mnt/c/Users/<votre_nom_windows>/Downloads)
python3 -m zipfile -e ~/Downloads/Kit_BigData_Spark_Etudiants_v3.zip ~/kit
mkdir -p data/raw && cp -r ~/kit/skeleton/data/echantillon/J1 data/raw/
ls data/raw/J1          # capteurs  clients  commandes  logs_web  produits
```

**2. Sel de pseudonymisation.** Les e-mails et les adresses IP sont remplacés par une empreinte salée. Le sel ne va jamais dans Git : il se transmet à la main entre les membres de l'équipe. Une équipe qui reprend la plateforme crée le sien :

```bash
openssl rand -hex 32 > ~/.globaltech_sel && chmod 600 ~/.globaltech_sel
```

**3. Cluster** (premier build : environ 30 minutes, surtout le téléchargement de Hadoop ; en cas de problème : [GUIDE_CLUSTER.md](docker/GUIDE_CLUSTER.md))

```bash
cd docker
docker compose build namenode
docker compose up -d --no-build --pull never
cd ..
docker exec client bash /workspace/scripts/init_hdfs.sh          # dossiers HDFS, droits, quotas ; finit par « HDFS prêt. »
```

**4. Première livraison**

```bash
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/charger_donnees.sh J1
docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT="$(cat ~/.globaltech_sel)" client bash /workspace/scripts/lancer_pipeline.sh J1 2>/dev/null
```

Chaque job se termine par `fin du job … en échec : aucune`. Sur l'échantillon J1, le bronze affiche `commandes : OK en … s (lues 101200, écrites 101200) ; dont 56 mal formées`.

**5. Vérifier**

```bash
docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/scripts/verifier_silver.py 2>/dev/null | tail -3
docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/scripts/verifier_gold.py 2>/dev/null | tail -3
docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py 2>/dev/null
docker exec client bash /workspace/scripts/lancer_tests.sh
```

Les deux vérifications finissent par `TOTAL : TOUT EST OK` (leurs valeurs de référence sont celles de l'échantillon J1), l'audit liste les trois jobs en `OK`, les tests passent.

Interfaces web : HDFS http://localhost:9870, YARN http://localhost:8088, historique Spark http://localhost:18080.

**Ensuite** : streaming capteurs, MapReduce contre Spark, benchmark, simulation de panne, rejeu d'une livraison, incidents : [runbook](docs/RUNBOOK.md#4-lancer-les-jobs).

## Organisation de l'équipe

Il n'y a pas de serveur partagé : chaque membre reconstruit toute la plateforme **sur sa propre machine**, à partir de Git et du kit. C'est notre test de reproductibilité. Chacun termine sa partie, ouvre une pull request, puis le suivant fait `git pull` et relance toutes les étapes ; une étape qui échoue chez lui est un bug de reproductibilité, que le précédent corrige.

| Ordre | Membre | Lots | Rôle (énoncé) |
|---|---|---|---|
| 1 | Mohamed-Chiha | 0, 1, 2 | architecte plateforme |
| 2 | Gauthier-Damien | 3, 4 | data engineer batch |
| 3 | TAKARROUHT-Hamza | 5, 6 | data engineer streaming |
| 4 | Arch-Tux | 7, 8, 9 | performance, qualité et delivery |

Seules les données du kit et le sel de pseudonymisation (`~/.globaltech_sel`) ne sont pas dans Git.

## À savoir

- Arrêter : `cd docker && docker compose stop`. Relancer : `docker compose start`.
- **Ne jamais taper `docker compose down -v`** : `-v` efface HDFS. `down` sans `-v` garde les données.
- Après la relance d'un DataNode, les trois comptes de blocs doivent être égaux : `docker exec client hdfs dfsadmin -report 2>/dev/null | grep "Num of Blocks"`. Sinon, `docker restart namenode` ([fiche d'incident](docs/lot8/FICHE_INCIDENT_DATANODE.md)).
- Un seul job Spark à la fois : un job occupe environ 3,5 Go des 5 Go de YARN ([runbook](docs/RUNBOOK.md#55-un-job-reste-bloqué-sans-ressources)).
- Après un `git pull` qui modifie `docker/`, reconstruire l'image et recréer les conteneurs ([runbook](docs/RUNBOOK.md#24-après-un-git-pull)).
