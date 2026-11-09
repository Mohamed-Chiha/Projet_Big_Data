# Guide de relance du cluster GlobalTech

Ce guide permet à une personne extérieure au groupe de relancer le cluster Hadoop + Spark **en moins de 10 minutes** (hors premier téléchargement).

## 1. Prérequis

| Élément | Minimum |
|---|---|
| Système | Linux (testé sur Ubuntu) |
| Docker et Docker Compose | Docker 24+ avec le plugin `docker compose` |
| RAM | 16 Go (fermer le navigateur pendant les traitements lourds) |
| Disque libre | 20 Go |
| Ports libres | 9870, 8088, 18080, 4040 |

## 2. Architecture

Tous les services utilisent **une seule image** (`globaltech/hadoop:1.0`), construite à partir du `Dockerfile`. Le rôle de chaque conteneur est choisi par le script `entrypoint.sh`.

| Service | Rôle | Mémoire max | Interface web |
|---|---|---|---|
| `namenode` | Annuaire HDFS : sait quel bloc est sur quel DataNode | 1 Go | http://localhost:9870 |
| `datanode1`, `datanode2`, `datanode3` | Stockent les blocs (réplication 3) | 640 Mo chacun | — |
| `resourcemanager` | Chef YARN : distribue mémoire et CPU aux jobs | 1 Go | http://localhost:8088 |
| `nodemanager1`, `nodemanager2` | Exécutent les tâches Spark et MapReduce (2,5 Go et 2 vCPU chacun pour YARN) | 3 Go chacun | — |
| `historyserver` | Historique des jobs Spark | 640 Mo | http://localhost:18080 |
| `client` | Poste de travail : lancement de `hdfs`, `spark-submit`, `pytest` | 1,5 Go | http://localhost:4040 (job en cours) |

Versions : Hadoop 3.3.6, Spark 3.5.1, Java 11, Python 3.10.

## 3. Fichiers du dossier `docker/`

| Fichier | Contenu |
|---|---|
| `Dockerfile` | Construction de l'image : Java, Python, Hadoop, Spark |
| `entrypoint.sh` | Démarre le bon service selon le rôle ; formate le NameNode au premier démarrage |
| `docker-compose.yml` | Les 9 services, leurs ports, volumes et limites mémoire |
| `conf/core-site.xml` | Adresse de HDFS (`hdfs://namenode:8020`) |
| `conf/hdfs-site.xml` | Réplication 3, dossiers de stockage |
| `conf/yarn-site.xml` | Ressources des NodeManagers, logs des jobs |
| `conf/mapred-site.xml` | MapReduce sur YARN, mémoire par tâche |
| `conf/spark-defaults.conf` | Spark sur YARN, mémoire des exécuteurs, historique dans HDFS |

## 4. Démarrer le cluster

Depuis la racine du projet :

    cd docker
    docker compose up -d --build

Le **premier** lancement télécharge Hadoop et Spark (environ 1 Go) : comptez 5 à 15 minutes selon la connexion. Les lancements suivants prennent moins d'une minute.

Attendre ensuite 30 secondes que les services s'inscrivent les uns auprès des autres.

## 5. Vérifier que tout fonctionne

**Les 9 conteneurs tournent :**

    docker compose ps

Résultat attendu : 9 lignes avec l'état `running`.

**HDFS voit ses 3 DataNodes :**

    docker exec namenode hdfs dfsadmin -report | grep "Live datanodes"

Résultat attendu : `Live datanodes (3):`

**YARN voit ses 2 NodeManagers :**

    docker exec resourcemanager yarn node -list

Résultat attendu : `Total Nodes:2`, avec les deux nœuds en `RUNNING`.

**La réplication fonctionne :**

    docker exec namenode bash -c "echo 'test' > /tmp/t.txt && hdfs dfs -mkdir -p /test && hdfs dfs -put -f /tmp/t.txt /test/"
    docker exec namenode hdfs fsck /test/t.txt -files -blocks -locations

Résultat attendu : `Live_repl=3` et `Status: HEALTHY`.

## 6. Tester un job

**MapReduce sur YARN :**

    docker exec namenode yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.6.jar pi 2 10

Résultat attendu : `Estimated value of Pi is 3.8...`

**Spark sur YARN :**

    docker exec client spark-submit /opt/spark/examples/src/main/python/pi.py 10

Résultat attendu : `Pi is roughly 3.14...`

Les deux jobs doivent apparaître sur http://localhost:8088, et le job Spark sur http://localhost:18080.

## 7. Travailler dans le cluster

Ouvrir un terminal dans le conteneur client :

    docker exec -it client bash

Le dossier du projet y est visible dans `/workspace` : une modification faite sur le PC est immédiatement visible dans le conteneur.

Exemple pour lancer un traitement du projet :

    docker exec client spark-submit /workspace/src/bronze/ingestion.py

## 8. Arrêter le cluster

| Commande | Effet |
|---|---|
| `docker compose stop` | Arrête les conteneurs, garde tout. Relance avec `docker compose start` |
| `docker compose down` | Supprime les conteneurs, **garde les données HDFS**. Relance avec `docker compose up -d` |
| `docker compose down -v` | ⚠️ Supprime aussi **toutes les données HDFS** (repart de zéro) |

## 9. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `Live datanodes (0)` juste après le démarrage | DataNodes pas encore inscrits | Attendre 30 à 60 secondes |
| Un service manque dans `docker compose ps` | Erreur d'indentation dans le YAML | `docker compose config --services` doit lister 9 services |
| Un conteneur est en `Exited` | Erreur au démarrage | `docker compose logs <service>` |
| HDFS refuse d'écrire (« Safe mode is ON ») | Démarrage en cours | Attendre, ou `docker exec namenode hdfs dfsadmin -safemode leave` |
| Job Spark bloqué en `ACCEPTED` | Mémoire YARN occupée par d'anciens jobs | `docker exec client yarn application -list` puis `yarn application -kill <id>` |
| `Cannot connect to the Docker daemon` | Docker n'est pas démarré | `sudo systemctl enable --now docker` |
| `error: ... does not have a commit checked out` lors d'un `git add` | Un dossier `.git` en trop dans `docker/` | `rm -rf docker/.git` |
| PC très lent | RAM saturée | Fermer le navigateur ; `docker stats` pour voir la consommation |
