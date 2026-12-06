
# Guide du cluster Hadoop / Spark — GlobalTech

Ce document présente l'architecture, le démarrage et l'exploitation du cluster Hadoop / Spark du projet **GlobalTech**.
Il permet à un membre de l'équipe de lancer le cluster, de vérifier son fonctionnement et d'exécuter des traitements sans assistance.
Le guide s'applique à **Windows (WSL2), Linux et macOS**, à condition que l'environnement Docker soit correctement configuré.

> **Prérequis :** avant toute utilisation, suivre le [Guide d'installation](../Installation.md).
>
> Les commandes ci-dessous doivent être exécutées depuis le terminal utilisé lors de l'installation : Ubuntu/WSL2 sous Windows, terminal Linux ou terminal macOS.

---

## 1. Présentation du cluster

Le projet repose sur un cluster Hadoop et Spark conteneurisé avec Docker Compose.

Il comprend **9 conteneurs**, répartis entre trois composants principaux :

- **HDFS** : stockage distribué et réplication des données.
- **YARN** : allocation des ressources et exécution des applications.
- **Apache Spark** : traitement distribué des données.

### 1.1. Technologies

| Technologie | Version |
|---|---|
| Hadoop | 3.3.6 |
| Apache Spark | 3.5.1 |
| Java | 11 |
| Python | 3 (Ubuntu 22.04) |
| Docker | Docker Engine / Docker Desktop |
| Orchestration | Docker Compose v2 |

Les composants Hadoop, Spark, Java et Python sont intégrés dans l'image Docker du projet.

### 1.2. Composition du cluster

| Service | Composant | Fonction | Mémoire max |
|---|---|---|---|
| `namenode` | HDFS | Gestion des métadonnées et des blocs | 1 Gio |
| `datanode1` | HDFS | Stockage distribué | 640 Mio |
| `datanode2` | HDFS | Stockage distribué | 640 Mio |
| `datanode3` | HDFS | Stockage distribué | 640 Mio |
| `resourcemanager` | YARN | Gestion des ressources et applications | 1 Gio |
| `nodemanager1` | YARN | Exécution des tâches distribuées | 3 Gio |
| `nodemanager2` | YARN | Exécution des tâches distribuées | 3 Gio |
| `historyserver` | Spark | Consultation de l'historique des applications | 640 Mio |
| `client` | Client | Exécution des commandes et traitements | 1,5 Gio |

Les limites mémoire sont définies dans `docker-compose.yml`.

Elles représentent environ **12 Gio cumulés**, sans constituer une réservation permanente de mémoire.

### 1.3. Organisation des services

```text
                 ┌────────────────────┐
                 │       Client       │
                 │ HDFS / YARN / Spark│
                 └─────────┬──────────┘
                           │
           ┌───────────────┴────────────────┐
           │                                │
           ▼                                ▼
    ┌──────────────┐                ┌────────────────┐
    │   NameNode   │                │ ResourceManager│
    │     HDFS     │                │      YARN      │
    └──────┬───────┘                └────────┬───────┘
           │                                │
     ┌─────┼─────┐                    ┌──────┴──────┐
     │     │     │                    │             │
     ▼     ▼     ▼                    ▼             ▼
    DN1   DN2   DN3                  NM1           NM2

           ┌──────────────────────────────┐
           │     Spark History Server     │
           │  Consultation de l'historique│
           └──────────────────────────────┘
```

- Le **NameNode** gère les métadonnées HDFS.
- Les **DataNodes** stockent les blocs de données.
- Le **ResourceManager** répartit les ressources disponibles.
- Les **NodeManagers** exécutent les tâches des applications YARN.
- Le **History Server** permet de consulter les événements des applications Spark lorsque leur journalisation est configurée.
- Le **Client** fournit un environnement pour exécuter les commandes et traitements.

Tous les conteneurs communiquent via le réseau Docker `hadoop`.

---

## 2. Organisation des fichiers

Le cluster est défini dans le dossier `docker/`.

```text
docker/
├── Dockerfile
├── docker-compose.yml
├── entrypoint.sh
├── GUIDE_CLUSTER.md
└── conf/
    ├── core-site.xml
    ├── hdfs-site.xml
    ├── yarn-site.xml
    ├── mapred-site.xml
    └── spark-defaults.conf
```

| Fichier | Responsabilité |
|---|---|
| `Dockerfile` | Construction de l'image Hadoop / Spark |
| `docker-compose.yml` | Déclaration des neuf services |
| `entrypoint.sh` | Démarrage des services selon leur rôle |
| `core-site.xml` | Configuration générale HDFS |
| `hdfs-site.xml` | Configuration du stockage HDFS |
| `yarn-site.xml` | Configuration des ressources YARN |
| `mapred-site.xml` | Configuration MapReduce |
| `spark-defaults.conf` | Configuration par défaut de Spark |

### 2.1. Image Docker commune

Les neuf conteneurs utilisent la même image :

```text
globaltech/hadoop:1.0
```

Cette image est **construite localement** depuis le `Dockerfile`.

Le service `namenode` porte la configuration de construction dans `docker-compose.yml`. Les autres services réutilisent l'image produite.

Le script `entrypoint.sh` sélectionne le processus à démarrer selon la commande transmise à chaque conteneur.

---

## 3. Construction et lancement du cluster

### 3.1. Préparer le démarrage

Vérifier que le moteur Docker est démarré.

Sous Windows et macOS, Docker Desktop doit être opérationnel. Sous Linux natif, Docker Engine doit être actif.

Depuis la racine du dépôt :

```bash
cd docker
```

Vérifier la configuration Compose :

```bash
docker compose config
```

Afficher les services déclarés :

```bash
docker compose config --services
```

**Résultat attendu :** neuf services.

### 3.2. Premier lancement - Construire l'image

Lors de la première utilisation, construire explicitement l'image Docker :

```bash
docker compose build namenode
```

Cette commande :

1. Récupère l'image Java 11 de base.
2. Installe les outils et dépendances Python.
3. Télécharge Hadoop 3.3.6.
4. Télécharge Spark 3.5.1.
5. Intègre les fichiers de configuration.
6. Crée l'image `globaltech/hadoop:1.0`.

> **Attention :** le premier téléchargement peut être long.
>
> L'archive Hadoop représente à elle seule environ 696 Mio. La durée totale dépend du débit de connexion et des serveurs Apache.
>
> Ne pas considérer une longue étape `RUN curl` comme une erreur tant que le téléchargement progresse.

Vérifier la création de l'image :

```bash
docker image ls globaltech/hadoop
```

Résultat attendu : une image possédant le tag `1.0`.

### 3.3. Démarrer les neuf conteneurs

Une fois l'image construite :

```bash
docker compose up -d --no-build --pull never
```

Cette commande :

- Crée les conteneurs si nécessaire.
- Démarre les neuf services en arrière-plan.
- Utilise l'image locale existante.
- Évite de tenter de récupérer `globaltech/hadoop:1.0` depuis Docker Hub.

Vérifier les conteneurs :

```bash
docker compose ps
```

**Résultat attendu :** neuf conteneurs démarrés.

> Docker Compose démarre les services en respectant leurs dépendances, mais ne garantit pas que HDFS ou YARN soient immédiatement opérationnels.
>
> Attendre leur initialisation avant de lancer les traitements.

### 3.4. Lancements suivants

Après un arrêt normal du cluster, depuis le dossier `docker/` :

```bash
docker compose up -d --no-build --pull never
```

Si les conteneurs ont simplement été arrêtés avec `docker compose stop`, il est également possible d'utiliser :

```bash
docker compose start
```

Il n'est pas nécessaire de reconstruire l'image à chaque lancement.

### 3.5. Reconstruire après une modification

Si le `Dockerfile`, les fichiers de configuration intégrés à l'image ou le script `entrypoint.sh` ont été modifiés :

```bash
docker compose build namenode
docker compose up -d --no-build --pull never
```

Docker Compose recrée les conteneurs concernés lorsque leur image a changé.

---

## 4. Vérification du fonctionnement

Le démarrage des conteneurs ne suffit pas à garantir que le cluster fonctionne.

Les vérifications suivantes permettent de valider successivement Docker, HDFS et YARN.

### 4.1. Vérifier les conteneurs

```bash
docker compose ps
```

Tous les services doivent être démarrés.

Pour afficher également les conteneurs arrêtés :

```bash
docker compose ps -a
```

Pour consulter les journaux :

```bash
docker compose logs --tail=100
```

### 4.2. Vérifier HDFS

Contrôler l'état du système de fichiers :

```bash
docker exec namenode hdfs dfsadmin -report
```

Le cluster doit détecter **trois DataNodes actifs**.

Pour afficher uniquement le nombre de DataNodes :

```bash
docker exec namenode hdfs dfsadmin -report | grep "Live datanodes"
```

Résultat attendu :

```text
Live datanodes (3):
```

Si les trois DataNodes ne sont pas encore présents, vérifier leur démarrage et leurs journaux.

### 4.3. Vérifier YARN

Afficher les NodeManagers enregistrés :

```bash
docker exec resourcemanager yarn node -list
```

Résultat attendu :

```text
Total Nodes:2
```

Les deux NodeManagers doivent apparaître dans l'état `RUNNING`.

Cette vérification confirme que YARN dispose de nœuds pour exécuter les applications.

### 4.4. Vérifier le stockage HDFS

Créer un fichier de test dans le conteneur NameNode :

```bash
docker exec namenode bash -c \
  "echo 'GlobalTech HDFS Test' > /tmp/test-hdfs.txt"
```

Créer un dossier sur HDFS :

```bash
docker exec namenode hdfs dfs -mkdir -p /test
```

Envoyer le fichier :

```bash
docker exec namenode hdfs dfs -put -f /tmp/test-hdfs.txt /test/
```

Vérifier sa présence :

```bash
docker exec namenode hdfs dfs -ls /test
```

Lire le contenu :

```bash
docker exec namenode hdfs dfs -cat /test/test-hdfs.txt
```

Résultat attendu :

```text
GlobalTech HDFS Test
```

Contrôler les blocs et leur réplication :

```bash
docker exec namenode hdfs fsck /test/test-hdfs.txt -files -blocks -locations
```

Résultat attendu si la configuration HDFS demande trois répliques et que les trois DataNodes sont disponibles :

- Fichier accessible.
- Statut `HEALTHY`.
- Trois répliques disponibles pour le bloc.

> Si la réplication n'atteint pas trois copies, vérifier la configuration HDFS et la disponibilité des DataNodes avant de conclure à une panne.

---

## 5. Tester les traitements distribués

Les tests suivants permettent de vérifier l'exécution des applications Hadoop et Spark.

### 5.1. Tester MapReduce sur YARN

Exécuter l'exemple de calcul de Pi fourni avec Hadoop :

```bash
docker exec namenode yarn jar \
  /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.6.jar \
  pi 2 10
```

Ce test exécute un calcul MapReduce à partir d'un échantillonnage de points.

**Résultat attendu :**

- Le job est accepté puis exécuté par YARN.
- L'application se termine avec succès.
- Une estimation de Pi est affichée.

La valeur obtenue est approximative et peut varier.

### 5.2. Tester Apache Spark

Exécuter l'exemple PySpark fourni avec Spark :

```bash
docker exec client spark-submit \
  /opt/spark/examples/src/main/python/pi.py 10
```

**Résultat attendu :**

- Une application Spark est lancée.
- Des tâches sont exécutées.
- Le programme affiche une estimation de Pi.
- L'application se termine sans erreur.

Le mode d'exécution (local ou YARN) dépend de la configuration contenue dans `spark-defaults.conf`.

Pour confirmer une exécution sur YARN, vérifier la présence de l'application dans ResourceManager.

### 5.3. Interfaces de supervision

| Interface | Adresse | Utilisation |
|---|---|---|
| HDFS NameNode | http://localhost:9870 | État HDFS, DataNodes, stockage |
| YARN ResourceManager | http://localhost:8088 | Applications et ressources YARN |
| Spark History Server | http://localhost:18080 | Historique des applications Spark |
| Spark Application UI | http://localhost:4040 | Suivi d'une application Spark active |

Ces ports sont publiés par le fichier `docker-compose.yml`.

> Le port 4040 n'est disponible que lorsqu'une application Spark active expose son interface sur ce port.
>
> L'affichage des applications dans le Spark History Server nécessite une journalisation des événements Spark correctement configurée.

---

## 6. Travailler avec le cluster

### 6.1. Ouvrir le conteneur client

Le conteneur `client` constitue le point d'entrée prévu pour les travaux du projet.

Ouvrir un terminal interactif :

```bash
docker exec -it client bash
```

À l'intérieur du conteneur, le dépôt est monté dans :

```text
/workspace
```

Le dossier est partagé avec le système hôte.

Les modifications apportées aux fichiers du projet sont donc visibles à la fois depuis le poste de développement et depuis le conteneur.

### 6.2. Exécuter des commandes sans terminal interactif

Il est également possible d'exécuter directement des commandes depuis le terminal hôte.

Exemple HDFS :

```bash
docker exec client hdfs dfs -ls /
```

Exemple YARN :

```bash
docker exec client yarn application -list
```

Exemple Spark :

```bash
docker exec client spark-submit \
  /opt/spark/examples/src/main/python/pi.py 10
```

### 6.3. Exécuter les traitements du projet

Les scripts Python du dépôt sont accessibles dans `/workspace`.

Exemple générique :

```bash
docker exec client spark-submit /workspace/chemin/vers/script.py
```

Remplacer le chemin par celui du traitement à exécuter.

Les paramètres Spark nécessaires dépendent du traitement et de la configuration du cluster.

---

## 7. Gestion et arrêt du cluster

### 7.1. Arrêter les services

Depuis le dossier `docker/` :

```bash
docker compose stop
```

Cette commande arrête les conteneurs sans les supprimer.

Pour les redémarrer :

```bash
docker compose start
```

### 7.2. Supprimer les conteneurs sans effacer HDFS

```bash
docker compose down
```

Cette commande supprime les conteneurs et le réseau Compose associé, mais conserve les volumes Docker nommés.

Le cluster peut ensuite être recréé :

```bash
docker compose up -d --no-build --pull never
```

### 7.3. Persistance des données

Le fichier Compose définit quatre volumes persistants :

| Volume | Service | Données conservées |
|---|---|---|
| `namenode` | NameNode | Métadonnées HDFS |
| `datanode1` | DataNode 1 | Blocs de données |
| `datanode2` | DataNode 2 | Blocs de données |
| `datanode3` | DataNode 3 | Blocs de données |

Les volumes permettent de conserver les données HDFS après l'arrêt ou la suppression normale des conteneurs.

Le dépôt est également monté dans le conteneur `client`, depuis le dossier parent `docker/`.

### 7.4. Réinitialisation complète

**Attention : opération destructive.**

```bash
docker compose down -v
```

Cette commande supprime les conteneurs **ainsi que les volumes Docker nommés du projet**.

Conséquences :

- Suppression des métadonnées HDFS persistantes.
- Suppression des blocs stockés sur les DataNodes.
- Réinitialisation du stockage HDFS au prochain lancement.

Le script `entrypoint.sh` reformate automatiquement le NameNode si son volume ne contient pas encore de métadonnées initialisées.

**Ne pas utiliser `down -v` pour un simple redémarrage du cluster.**

---

## 8. Diagnostic et dépannage

### 8.1. Commandes de diagnostic

Afficher les conteneurs :

```bash
docker compose ps -a
```

Afficher les journaux :

```bash
docker compose logs --tail=100
```

Afficher les journaux d'un service :

```bash
docker compose logs namenode
```

Suivre les journaux en temps réel :

```bash
docker compose logs -f
```

Vérifier les ressources utilisées :

```bash
docker stats
```

Vérifier la configuration Compose :

```bash
docker compose config
```

### 8.2. Problèmes courants

| Symptôme | Cause possible | Action recommandée |
|---|---|---|
| `pull access denied for globaltech/hadoop:1.0` | Image absente localement | Exécuter `docker compose build namenode` |
| Construction très longue sur `RUN curl` | Téléchargement Hadoop ou Spark lent | Vérifier la connexion, laisser progresser ou relancer après un échec |
| Erreur `COPY conf/...` | Fichier de configuration absent | Vérifier le dossier `docker/conf/` |
| Un conteneur apparaît en `Exited` | Erreur au démarrage | Lire ses journaux |
| `Live datanodes (0)` | HDFS en cours d'initialisation ou DataNodes indisponibles | Vérifier les journaux du NameNode et des DataNodes |
| Un seul NodeManager apparaît | NodeManager non enregistré | Vérifier les journaux du service concerné |
| HDFS est en Safe Mode | Initialisation ou problème de stockage | Vérifier l'état HDFS et les DataNodes |
| Job YARN bloqué en `ACCEPTED` | Ressources indisponibles ou configuration incompatible | Examiner ResourceManager et les ressources disponibles |
| Spark History Server vide | Journalisation Spark absente ou inaccessible | Vérifier `spark-defaults.conf` et `/spark-logs` |
| Interface web inaccessible | Service arrêté ou port indisponible | Vérifier `docker compose ps` et les journaux |
| Machine lente ou conteneurs instables | Mémoire insuffisante | Vérifier `docker stats` et les limites mémoire |

### 8.3. Vérifier le Safe Mode HDFS

```bash
docker exec namenode hdfs dfsadmin -safemode get
```

Si HDFS reste bloqué en Safe Mode, vérifier d'abord les DataNodes et la disponibilité des blocs.

Ne pas forcer la sortie du Safe Mode sans avoir identifié la cause du blocage.

### 8.4. Examiner les applications YARN

Lister les applications :

```bash
docker exec client yarn application -list
```

Afficher le détail d'une application :

```bash
docker exec client yarn application -status ID_APPLICATION
```

Remplacer `ID_APPLICATION` par l'identifiant réel.

Si nécessaire, arrêter une application bloquée :

```bash
docker exec client yarn application -kill ID_APPLICATION
```

### 8.5. Vérifier un téléchargement Hadoop

En cas de problème pendant la construction de l'image :

```bash
curl -IL --max-time 30 \
  https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
```

Une réponse HTTP `200 OK` confirme que le serveur répond, mais ne garantit pas la vitesse de téléchargement de l'archive.

---

## 9. Procédure de validation rapide

Cette procédure résume les contrôles à effectuer après le démarrage du cluster.

| Étape | Commande | Résultat attendu |
|---|---|---|
| 1. Conteneurs | `docker compose ps` | 9 services démarrés |
| 2. HDFS | `docker exec namenode hdfs dfsadmin -report` | 3 DataNodes actifs |
| 3. YARN | `docker exec resourcemanager yarn node -list` | 2 NodeManagers RUNNING |
| 4. Stockage | `docker exec namenode hdfs dfs -ls /` | Accès HDFS fonctionnel |
| 5. MapReduce | Exemple de calcul de Pi | Application terminée avec succès |
| 6. Spark | Exemple PySpark de calcul de Pi | Traitement terminé sans erreur |

**Le cluster peut être considéré comme opérationnel pour les tests du projet lorsque les services nécessaires sont démarrés et que les vérifications HDFS, YARN et Spark réussissent.**

---

## 10. Documentation complémentaire

- [Installation de l'environnement](../Installation.md)
- [Documentation Apache Hadoop](https://hadoop.apache.org/docs/r3.3.6/)
- [Documentation Apache Spark 3.5.1](https://spark.apache.org/docs/3.5.1/)
- [Documentation Docker Compose](https://docs.docker.com/compose/)
