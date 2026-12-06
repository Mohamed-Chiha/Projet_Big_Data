# Runbook d'exploitation

Pour une équipe qui reprend la plateforme : la démarrer, lancer chaque job, vérifier qu'il a bien tourné, réagir à un incident.
L'installation (Docker, Git, kit de données) est dans le [README](../README.md#démarrer) ; les tables sont décrites dans le [dictionnaire de données](DICTIONNAIRE_DONNEES.md).

Toutes les commandes se tapent **sur la machine hôte, à la racine du dépôt**. Les jobs tournent dans le conteneur `client`, qui voit le dépôt dans `/workspace`, et s'exécutent sur YARN.

## Sommaire

1. [La plateforme en bref](#1-la-plateforme-en-bref)
2. [Démarrer, arrêter, contrôler le cluster](#2-démarrer-arrêter-contrôler-le-cluster)
3. [Vérifier une exécution](#3-vérifier-une-exécution)
4. [Lancer les jobs](#4-lancer-les-jobs)
5. [Réagir à un incident](#5-réagir-à-un-incident)
6. [Maintenance](#6-maintenance)
7. [Aide-mémoire](#7-aide-mémoire)

## 1. La plateforme en bref

### Conteneurs

| Conteneur | Rôle | Interface web | Mémoire max |
|---|---|---|---|
| `namenode` | annuaire HDFS : quels blocs, sur quels DataNodes | http://localhost:9870 | 1 Go |
| `datanode1` à `datanode3` | stockage des blocs HDFS (3 copies de chaque bloc) | — | 640 Mo chacun |
| `resourcemanager` | YARN : attribue mémoire et cœurs aux jobs | http://localhost:8088 | 1 Go |
| `nodemanager1`, `nodemanager2` | YARN : exécutent les tâches (2 560 Mo et 2 cœurs chacun) | — | 3 Go chacun |
| `historyserver` | historique des jobs Spark terminés | http://localhost:18080 | 640 Mo |
| `client` | point d'entrée : `spark-submit`, `hdfs`, `yarn`, tests | http://localhost:4040 pendant un job | 1,5 Go |

Chaque conteneur a une adresse IP fixe (`172.28.0.0/24`, voir `docker/docker-compose.yml`) : c'est la prévention de l'incident du lot 8 ([fiche d'incident](lot8/FICHE_INCIDENT_DATANODE.md)).

### Zones HDFS

Créées par `scripts/init_hdfs.sh`, propriétaire `etl:hadoop`, en `755` : tout le monde lit, seul `etl` écrit (preuve : [docs/lot9/droits_hdfs.txt](lot9/droits_hdfs.txt)). Les quotas comptent les 3 copies : 15 Go de quota = 5 Go de données.

| Zone | Contenu | Quota |
|---|---|---|
| `/raw/<J>/` | fichiers bruts d'une livraison, copiés par `charger_donnees.sh` | 15 Go |
| `/bronze` | livraisons en Parquet, tout en texte, partition `ingest_date` | 15 Go |
| `/silver` | données typées, contrôlées, dédupliquées, pseudonymisées | 15 Go |
| `/rejects` | lignes écartées, avec motif. `clients`, `clients_doublons` et `logs_web` en `700` : données personnelles en clair | 3 Go |
| `/gold` | modèle en étoile, indicateurs, agrégats capteurs | 5 Go |
| `/landing/capteurs` | fichiers capteurs déposés par `rejouer_capteurs.sh` | 2 Go |
| `/checkpoints/capteurs` | état et progression du streaming (un dossier par requête) | 10 Go |
| `/audit/executions` | table d'audit : une ligne par étape de chaque job | 1 Go |

### Conventions

| Réglage | Où | Pourquoi |
|---|---|---|
| `-e HADOOP_USER_NAME=etl` | tout job qui écrit dans le lac | les zones n'acceptent que `etl` en écriture |
| `-e PSEUDO_SALT="$(cat ~/.globaltech_sel)"` | silver uniquement | sel de pseudonymisation. **Jamais dans Git**, transmis à la main entre membres de l'équipe. Le même sel doit servir pour toutes les livraisons |
| `PIPELINE_ENV=local` | facultatif | même code sur Spark local et disque (`config/local.yaml`), sans cluster |
| `PIPELINE_STOCKAGE=…` | facultatif | autre racine pour toutes les zones (démonstration, mesure) sans toucher au vrai lac |
| `config/pipeline.yaml` | dépôt | chemins, périodes des livraisons, seuils, watermark : rien n'est écrit en dur dans le code |

Le code n'est pas copié dans l'image : chaque lancement zippe `src/` depuis le dépôt. Un `git pull` suffit pour changer le code ; seul un changement de `docker/` demande de reconstruire l'image ([§ 2.4](#24-après-un-git-pull)).

## 2. Démarrer, arrêter, contrôler le cluster

### 2.1 Démarrer et arrêter

```bash
cd docker
docker compose start         # relance des conteneurs existants
docker compose stop          # arrêt, données conservées
docker compose up -d --no-build --pull never    # crée les conteneurs s'ils n'existent pas
cd ..
```

**Ne jamais taper `docker compose down -v`** : `-v` supprime les volumes, donc tout HDFS. `docker compose down` sans `-v` garde les données.

Après un démarrage, HDFS reste quelques secondes en *safe mode* (lecture seule, le temps que les DataNodes déclarent leurs blocs). Relance complète mesurée ([docs/lot9/relance_cluster.txt](lot9/relance_cluster.txt)) : `down` puis `up` en 14 s ; YARN prêt 9 s après le lancement du `up`, HDFS 38 s après ; premier job Spark sur YARN terminé **60 s** après le début du `down`.

### 2.2 Contrôle de santé (2 minutes)

| Contrôle | Commande | Attendu |
|---|---|---|
| 9 conteneurs actifs | `docker ps --format '{{.Names}} {{.Status}}'` | 9 lignes `Up` |
| HDFS accessible en écriture | `docker exec client hdfs dfsadmin -safemode get` | `Safe mode is OFF` |
| 3 DataNodes vivants, mêmes blocs | `docker exec client hdfs dfsadmin -report 2>/dev/null \| grep -E "Live datanodes\|Num of Blocks"` | `Live datanodes (3)`, puis trois nombres égaux |
| Fichiers sains | `docker exec client hdfs fsck / 2>/dev/null \| grep Status` | `Status: HEALTHY` |
| 2 NodeManagers | `docker exec client yarn node -list 2>/dev/null \| grep -c RUNNING` | `2` |
| Aucun job oublié | `docker exec client yarn application -list 2>/dev/null` | `Total number of applications … :0` hors job en cours |
| Quotas | `docker exec client hdfs dfs -count -q -h -v /raw /bronze /silver /rejects /gold /checkpoints /landing /audit` | colonne `REM_SPACE_QUOTA` loin de 0 |

Trois comptes de blocs différents après la relance d'un DataNode : voir [§ 5.3](#53-un-datanode-est-arrêté-ou-ses-blocs-ne-sont-plus-comptés).

### 2.3 Premier démarrage sur une machine neuve

Suivre le [README](../README.md#démarrer) : build de l'image (environ 30 minutes la première fois, surtout le téléchargement de Hadoop), `up`, puis `init_hdfs.sh`. `init_hdfs.sh` peut être relancé sans risque : il ne fait que créer ce qui manque et remettre droits et quotas.

### 2.4 Après un `git pull`

| Ce qui a changé | À faire |
|---|---|
| `src/`, `scripts/`, `config/`, `tests/` | rien : le dépôt est monté dans `client`, le code part avec chaque job |
| `docker/conf/*`, `docker/Dockerfile`, `docker/entrypoint.sh` | `cd docker && docker compose build namenode && docker compose down && docker compose up -d --no-build --pull never && cd ..` |
| `docker/docker-compose.yml` | `cd docker && docker compose down && docker compose up -d --no-build --pull never && cd ..` |
| `scripts/init_hdfs.sh` | `docker exec client bash /workspace/scripts/init_hdfs.sh` |

Après un `down`/`up`, faire le contrôle de santé ([§ 2.2](#22-contrôle-de-santé-2-minutes)).

## 3. Vérifier une exécution

Quatre niveaux, du plus rapide au plus complet.

**1. La dernière ligne du job.** Chaque job (bronze, silver, gold, streaming) se termine par :

```
fin du job silver en 14.4 s : 4 étape(s), en échec : aucune
```

Sinon la liste des étapes en échec est affichée, et `spark-submit` sort avec un code non nul : `lancer_pipeline.sh` s'arrête alors au premier job en échec.

**2. La table d'audit**, une ligne par étape de chaque exécution ([colonnes](DICTIONNAIRE_DONNEES.md#auditexecutions)) :

```bash
docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py 2>/dev/null
docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py --job silver --executions 5 2>/dev/null
```

Elle affiche les dernières exécutions, le détail de la dernière de chaque job, les étapes en échec et la durée habituelle de chaque étape (exemple de sortie : [docs/lot8/audit_cluster.txt](lot8/audit_cluster.txt)).

| Statut | Sens | Réaction |
|---|---|---|
| `OK` | l'étape a tourné, ses contrôles sont bons | — |
| `ECART` | l'étape a tourné mais un contrôle a échoué : lignes perdues en bronze, lues ≠ propres + rejets + doublons en silver, table de faits incomplète en gold | [§ 5.1](#51-une-étape-est-en-ecart) |
| `ERREUR` | exception : l'étape n'a pas abouti | [§ 5.2](#52-une-étape-est-en-erreur) |
| `ARRET` | flux de streaming arrêté volontairement (Ctrl+C) | — |

Une étape deux fois plus longue que sa médiane habituelle (dernier tableau de `consulter_audit.py`) signale une dérive : volume en hausse, cluster chargé, DataNode lent.

**3. Les scripts de vérification**, qui affichent `[OK]` ou `[KO]` par contrôle :

| Après | Commande | Fin attendue |
|---|---|---|
| silver | `docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/scripts/verifier_silver.py` | `TOTAL : TOUT EST OK` |
| gold | `docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/scripts/verifier_gold.py` | `TOTAL : TOUT EST OK` |
| streaming | `docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/verifier_streaming.sh` | `Tous les contrôles sont OK.` |

`verifier_silver.py` et `verifier_gold.py` comparent aussi des **valeurs de référence calculées sur l'échantillon J1** (98 181 commandes propres, chiffre d'affaires de 110 805 798,08 €…). Après une autre livraison, ces contrôles de volume passent en `[KO]` sans que ce soit une erreur ; les contrôles de structure (égalité des comptes, unicité, clés présentes dans les dimensions, aucune colonne personnelle en clair) restent valables. `verifier_streaming.py` recalcule tout en batch à partir des fichiers déposés : il vaut pour n'importe quel flux.

**4. Les journaux**, si l'audit ne suffit pas :

| Source | Où | Contenu |
|---|---|---|
| Journal du job | `logs/<job>_<yyyyMMdd-HHmmss>.log` sur l'hôte ; le chemin exact est dans la colonne `journal` de l'audit | étapes, comptes, avertissements (changement de schéma), trace des erreurs |
| Interface YARN | http://localhost:8088 | état des applications, mémoire et cœurs utilisés |
| Spark History Server | http://localhost:18080 | étapes, tâches, plans d'exécution d'un job terminé ; l'`app_id` de l'audit est l'identifiant affiché |
| Journaux des exécuteurs | `docker exec client yarn logs -applicationId <app_id> 2>/dev/null \| less` | erreurs côté exécuteurs (mémoire, Python) |

## 4. Lancer les jobs

### 4.1 Une livraison de bout en bout

Une livraison (`J1`, `J2` ou `J3`) se traite dans l'ordre : chargement dans `/raw`, bronze, silver, gold. **Les livraisons se chargent dans l'ordre J1, J2, J3** : J2 et J3 ne contiennent que les nouveautés (versions de produits, clients modifiés).

```bash
# Les fichiers de la livraison doivent être dans data/raw/J1/ (voir data/README.md)
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/charger_donnees.sh J1
docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT="$(cat ~/.globaltech_sel)" client bash /workspace/scripts/lancer_pipeline.sh J1 2>/dev/null
docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py --executions 3 2>/dev/null
```

`lancer_pipeline.sh` enchaîne les trois jobs ci-dessous et s'arrête au premier en échec. Sur la livraison de démonstration (`tests/donnees`, une vingtaine de lignes), il prend 64 s, dont 38 s dans les jobs (bronze 9,5 s, silver 13,8 s, gold 14,5 s) : presque uniquement des frais fixes de démarrage Spark et YARN ([docs/lot9/memoire_conteneurs.txt](lot9/memoire_conteneurs.txt)).

### 4.2 Chaque job séparément

| Job | Commande | Lit | Écrit | Rejeu |
|---|---|---|---|---|
| Chargement | `docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/charger_donnees.sh J1` | `data/raw/J1/` | `/raw/J1/` | `put -f` remplace les fichiers |
| Bronze | `docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_bronze.sh J1 2>/dev/null` | `/raw/J1/` | `/bronze/*/ingest_date=J1` | remplace la partition du jour, sans doublon |
| Silver | `docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT="$(cat ~/.globaltech_sel)" client bash /workspace/scripts/lancer_silver.sh J1 2>/dev/null` | bronze | `/silver/*`, `/rejects/*` | voir ci-dessous |
| Gold | `docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_gold.sh 2>/dev/null` | silver | `/gold/*` | recalcul complet |

Ce que chaque job affiche quand tout va bien :

- **Bronze** : une ligne par table, `commandes : OK en … s (lues 101200, écrites 101200) ; dont 56 mal formées ; 0 lignes vides ignorées` (valeurs de l'échantillon J1). Lues = écrites : aucune ligne perdue.
- **Silver** : `commandes : OK en … s (lues 101200, écrites 98181, rejetées 1841, doublons 1178)`. Lues = écrites + rejetées + doublons, sinon l'étape passe en `ECART`.
- **Gold** : 13 étapes (4 dimensions, la table de faits, 8 indicateurs), puis `incidents web détectés : […]`.

**Règle du silver à connaître.** Les commandes et les logs sont traités livraison par livraison. Les produits (SCD type 2) et les clients sont **recalculés à partir de toutes les livraisons bronze jusqu'au jour demandé**. Relancer `lancer_silver.sh J1` après J2 remettrait donc produits et clients dans leur état de J1. Pour retraiter une ancienne livraison, limitez-la à ses tables puis relancez la dernière pour les référentiels :

```bash
S="-e HADOOP_USER_NAME=etl -e PSEUDO_SALT=$(cat ~/.globaltech_sel)"
docker exec $S client bash /workspace/scripts/lancer_silver.sh J1 commandes,logs_web 2>/dev/null
docker exec $S client bash /workspace/scripts/lancer_silver.sh J2 produits,clients 2>/dev/null
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_gold.sh 2>/dev/null
```

Le gold se relance après toute modification du silver : il est entièrement recalculé et reflète toujours toutes les livraisons.

### 4.3 Streaming capteurs

Trois requêtes Spark Structured Streaming lisent les fichiers déposés dans `/landing/capteurs`, chacune avec son checkpoint dans `/checkpoints/capteurs/<requête>` : `rejets`, `evenements` (vers `/silver/capteurs` et `/gold/capteurs_alertes`) et `fenetres` (vers `/gold/capteurs_fenetres`). Détails : [docs/LOT5_STREAMING.md](LOT5_STREAMING.md).

**Démonstration rapide** (traite les fichiers déjà déposés puis s'arrête) :

```bash
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/reinitialiser_streaming.sh
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/rejouer_capteurs.sh J1 --speed 100
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_streaming.sh --une-fois --fichiers-par-lot 6 2>/dev/null
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/verifier_streaming.sh 2>/dev/null
```

**Flux continu**, dans deux terminaux :

```bash
# Terminal 1 : le job, micro-lot toutes les 10 s ; Ctrl+C pour l'arrêter (statut ARRET dans l'audit)
docker exec -it -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_streaming.sh 2>/dev/null
# Terminal 2 : un fichier toutes les 5 s, comme en production
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/rejouer_capteurs.sh J1
```

| Besoin | Commande |
|---|---|
| Reprendre après un arrêt (volontaire ou non) | relancer `lancer_streaming.sh` : il repart du checkpoint, sans relire ni réécrire ce qui était validé |
| Prouver la reprise sans doublon | `docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/prouver_reprise_streaming.sh J1` |
| Repartir de zéro | `reinitialiser_streaming.sh` : vide le dépôt, les checkpoints et les trois sorties |
| Limiter la durée | `lancer_streaming.sh --duree 300` |

Les fenêtres d'une minute ne sont écrites qu'une fois closes par le watermark (6 minutes) : à l'arrêt du flux, les 6 dernières minutes de mesures ne sont pas encore dans `/gold/capteurs_fenetres`.

**Un flux continu occupe YARN.** Un job Spark prend environ 3,5 Go sur les 5 Go de YARN : un conteneur de 1 024 Mo pour le pilote YARN (512 Mo + 384 Mo de marge, arrondi au multiple de 256 Mo), plus deux exécuteurs de 1 280 Mo (768 Mo + 384 Mo de marge). Un second job démarre mais n'obtient aucun exécuteur ([§ 5.5](#55-un-job-reste-bloqué-sans-ressources)). Arrêtez le flux avant de lancer un batch.

### 4.4 Autres jobs

| Job | Commande | Détails |
|---|---|---|
| Tests (Spark local, 5 min environ) | `docker exec client bash /workspace/scripts/lancer_tests.sh` | aussi lancés par la CI sur chaque pull request |
| Script d'exemple, local puis cluster | `docker exec -e PIPELINE_ENV=local client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1 2>/dev/null` puis la même commande avec `-e HADOOP_USER_NAME=etl` au lieu de `PIPELINE_ENV=local` | [LOT8_INDUSTRIALISATION.md](LOT8_INDUSTRIALISATION.md) |
| MapReduce contre Spark (après le bronze J1) | `docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot6.sh J1` | [LOT6_MAPREDUCE_SPARK.md](LOT6_MAPREDUCE_SPARK.md) |
| Benchmark (45 min, cluster réservé) | `docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot7.sh tout` | [LOT7_PERFORMANCE.md](LOT7_PERFORMANCE.md) ; écrit sous `/tmp/bench7`, à supprimer ensuite |
| Réplication 3 contre erasure coding (après le benchmark), puis panne avec erasure coding (depuis l'hôte) | `docker exec client bash /workspace/scripts/comparer_erasure_coding.sh` puis `bash scripts/tester_panne_datanode_ec.sh` | [LOT7_PERFORMANCE.md](LOT7_PERFORMANCE.md) ; écrit sous `/tmp/bench7_ec` |
| Simulation de panne d'un DataNode (12 à 18 min, depuis l'hôte) | `bash scripts/simuler_panne_datanode.sh` | [fiche d'incident](lot8/FICHE_INCIDENT_DATANODE.md) |

## 5. Réagir à un incident

Pour chaque incident : le symptôme, le diagnostic, l'action, puis la vérification. Un incident nouveau se documente avec le modèle de la [fiche d'incident du lot 8](lot8/FICHE_INCIDENT_DATANODE.md) (symptôme, hypothèses, preuves, cause, correction, validation, prévention).

### 5.1 Une étape est en `ECART`

**Symptôme** : `en échec : [...]` en fin de job ; statut `ECART` dans l'audit ; colonne `message` renseignée.

| Message | Cause probable | Action |
|---|---|---|
| bronze : `N lignes attendues, M en bronze` | fichiers modifiés pendant l'ingestion, ou format inattendu | recharger la livraison (`charger_donnees.sh`), relancer le bronze du jour ; si l'écart reste, comparer `hdfs dfs -cat /raw/J1/<table>/* \| wc -l` au bronze |
| silver : `lignes lues différentes de propres + rejets + doublons` | une table écrite a été modifiée par un autre job pendant le calcul (deux silver en même temps), ou une règle mal écrite | vérifier qu'aucun autre job ne tournait (`yarn application -list`), relancer la table seule : `lancer_silver.sh J1 commandes` |
| gold : `la table de faits n'a pas une ligne par commande silver` | silver modifié pendant le gold | relancer `lancer_gold.sh` |

**Vérification** : nouvelle exécution en `OK` dans `consulter_audit.py`.

### 5.2 Une étape est en `ERREUR`

**Diagnostic** : colonne `message` de l'audit, puis le fichier de la colonne `journal`.

| Message ou trace | Cause | Action |
|---|---|---|
| `PSEUDO_SALT absent` | silver lancé sans le sel | ajouter `-e PSEUDO_SALT="$(cat ~/.globaltech_sel)"` |
| `Permission denied: user=root, access=WRITE` | job lancé sans `HADOOP_USER_NAME=etl` | relancer avec `-e HADOOP_USER_NAME=etl` |
| `PATH_NOT_FOUND` ou `Path does not exist: …/raw/J2/…` | livraison non chargée dans `/raw`, ou silver avant bronze | `charger_donnees.sh J2`, puis les jobs dans l'ordre |
| `En-têtes différents entre les fichiers` | les parts d'une même livraison n'ont pas les mêmes colonnes | livraison incohérente : la signaler au fournisseur, ne pas la charger |
| `DSQuotaExceededException` | zone pleine | [§ 5.6](#56-une-zone-hdfs-est-pleine) |
| `SafeModeException` | HDFS démarre encore | `docker exec client hdfs dfsadmin -safemode wait`, puis relancer |
| `Connection refused` vers `namenode:8020` ou `resourcemanager` | conteneur arrêté | contrôle de santé ([§ 2.2](#22-contrôle-de-santé-2-minutes)), `docker compose start` |
| `OutOfMemoryError`, `Container killed by YARN for exceeding memory limits`, exécuteur perdu | volume trop gros pour 768 Mo par exécuteur | voir les journaux des exécuteurs (`yarn logs`) ; augmenter `spark.executor.memory` dans `docker/conf/spark-defaults.conf` sans dépasser 2 560 Mo par NodeManager, puis reconstruire ([§ 2.4](#24-après-un-git-pull)) |

Les étapes d'un job sont indépendantes (sauf dimensions et faits du gold) : une table en erreur n'empêche pas les suivantes. Après correction, relancer seulement le job concerné.

### 5.3 Un DataNode est arrêté ou ses blocs ne sont plus comptés

**Symptôme** : `Live datanodes (2)`, un conteneur `datanodeN` absent de `docker ps`, ou trois comptes de blocs différents dans `dfsadmin -report`.

**Ce qui se passe** (mesuré au lot 8, [docs/lot8/panne/journal.txt](lot8/panne/journal.txt)) : les données restent lisibles, chaque bloc a encore 2 copies. Après 30 s de silence, le NameNode ne propose plus ce DataNode en lecture ; après 630 s, il le déclare mort. Avec 2 DataNodes et une réplication 3, il ne peut pas recréer la troisième copie : `fsck` reste `HEALTHY` mais compte des blocs sous-répliqués.

**Action** :

```bash
docker start datanode3                       # le conteneur se relance aussi seul (restart: unless-stopped)
docker exec client hdfs dfsadmin -report 2>/dev/null | grep -E "Live datanodes|Num of Blocks"
```

**Vérification** : `Live datanodes (3)`, trois comptes de blocs égaux, `fsck` sans bloc sous-répliqué après quelques secondes.

**Si les comptes restent différents** (un DataNode affiche beaucoup moins de blocs que les autres) : c'est l'incident du lot 8, une carte des blocs du NameNode désynchronisée. Redémarrer le NameNode la reconstruit à partir des DataNodes :

```bash
docker restart namenode
docker exec client hdfs dfsadmin -safemode wait
docker exec client hdfs dfsadmin -report 2>/dev/null | grep "Num of Blocks"
```

Ne jamais supprimer de fichier signalé par `fsck` avant d'avoir redémarré le NameNode : au lot 8, les blocs « manquants » étaient intacts sur les disques.

### 5.4 Un conteneur s'est arrêté seul

```bash
docker ps -a --format '{{.Names}} {{.Status}}'
docker inspect -f '{{.State.OOMKilled}} {{.State.ExitCode}}' <conteneur>
docker logs --tail 50 <conteneur>
```

`true 137` : tué faute de mémoire. Relancer (`docker start <conteneur>`). Si cela se répète, vérifier la mémoire donnée à Docker (16 Go recommandés sur la machine, environ 12 Go de limites cumulées) et fermer les autres applications. Les pics mesurés pendant un pipeline sont dans [docs/lot9/memoire_conteneurs.txt](lot9/memoire_conteneurs.txt).

### 5.5 Un job reste bloqué sans ressources

**Symptôme** : le job ne progresse pas ; `WARN … Initial job has not accepted any resources` ; dans http://localhost:8088, l'application est `ACCEPTED` ou `RUNNING` sans exécuteur.

**Cause** : un autre job occupe YARN, souvent un flux de streaming continu ou un job interrompu dont l'application n'est pas terminée ([§ 4.3](#43-streaming-capteurs)).

```bash
docker exec client yarn application -list 2>/dev/null
docker exec client yarn application -kill <application_id>
```

**Vérification** : `yarn application -list` vide, puis relancer le job. Un job tué n'écrit pas sa ligne d'audit : c'est normal.

### 5.6 Une zone HDFS est pleine

```bash
docker exec client hdfs dfs -count -q -h -v /raw /bronze /silver /rejects /gold /checkpoints /landing /audit
docker exec client hdfs dfs -du -h /bronze
```

`REM_SPACE_QUOTA` proche de 0 : supprimer ce qui n'est plus utile (par exemple `/raw/<J>` une fois le bronze vérifié : le bronze garde tout), ou augmenter le quota. Les quotas comptent les 3 copies, et un fichier en cours d'écriture réserve un bloc complet (128 Mo × 3) :

```bash
docker exec client hdfs dfsadmin -setSpaceQuota 30g /bronze
```

Reporter la nouvelle valeur dans `scripts/init_hdfs.sh`, sinon la prochaine relance du script la remet.

### 5.7 Le streaming ne repart pas

| Symptôme | Cause | Action |
|---|---|---|
| erreur au démarrage qui cite le checkpoint, après une modification du code des requêtes | le checkpoint ne correspond plus à la requête | `reinitialiser_streaming.sh` puis rejouer les fichiers |
| aucun micro-lot, aucune ligne lue | rien de nouveau dans `/landing/capteurs` | `docker exec client hdfs dfs -ls /landing/capteurs \| tail`, relancer `rejouer_capteurs.sh` |
| `DSQuotaExceededException` sur `/checkpoints` ou `/landing` | quota atteint (voir [§ 5.6](#56-une-zone-hdfs-est-pleine)) | vider `/landing/capteurs` des fichiers déjà traités, ou augmenter le quota |
| beaucoup d'événements « tardifs ignorés » dans le journal | retard des capteurs supérieur au watermark de 6 minutes | mesurer le retard (`retard_s` dans `/silver/capteurs`), ajuster `streaming.watermark` dans `config/pipeline.yaml`, puis repartir de zéro |

### 5.8 Une livraison est corrigée et doit être rejouée

Une livraison se rejoue sans créer de doublon : chaque job remplace ce qu'il avait écrit pour ce jour.

```bash
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/charger_donnees.sh J1
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_bronze.sh J1 2>/dev/null
# puis le silver selon la règle du § 4.2 (dernière livraison pour produits et clients), puis le gold
```

### 5.9 Le sel de pseudonymisation est perdu ou compromis

Sans le même sel, les empreintes changent : `email_hash` et `ip_hash` ne correspondent plus aux exécutions précédentes. Il n'y a aucun moyen de retrouver les anciennes empreintes, c'est voulu.

1. Créer un nouveau sel et le transmettre à l'équipe, hors Git : `openssl rand -hex 32 > ~/.globaltech_sel && chmod 600 ~/.globaltech_sel`.
2. Recalculer tout le silver pseudonymisé : `lancer_silver.sh <J> logs_web` pour chaque livraison, puis `lancer_silver.sh <dernière livraison> produits,clients` (les clients sont recalculés depuis le bronze).
3. Relancer le gold.

Le bronze garde les données brutes : c'est ce qui rend ce recalcul possible.

## 6. Maintenance

| Quoi | Pourquoi | Commande |
|---|---|---|
| `/spark-logs` (historique Spark) | grossit à chaque job, sans quota ni purge automatique | `docker exec client hdfs dfs -du -s -h /spark-logs` ; supprimer les plus anciens avec `hdfs dfs -rm` |
| `logs/` sur l'hôte | un fichier par exécution de job | supprimer les anciens fichiers ; l'audit garde le chemin, pas le contenu |
| `/audit/executions` | quelques Ko par exécution, un petit fichier par job | rien à faire avant des milliers d'exécutions |
| `/landing/capteurs` | fichiers capteurs déjà traités (quota 2 Go) | `reinitialiser_streaming.sh` entre deux démonstrations |
| `/tmp/bench7`, `/tmp/bench` | jeux de mesure des lots 6 et 7 (plusieurs Go) | `docker exec client hdfs dfs -rm -r -skipTrash /tmp/bench7` une fois les mesures faites |
| Disque Docker | images, volumes | `docker system df` |

## 7. Aide-mémoire

```bash
# Santé
docker exec client hdfs dfsadmin -report 2>/dev/null | grep -E "Live datanodes|Num of Blocks"
docker exec client hdfs fsck / 2>/dev/null | grep Status
docker exec client yarn application -list 2>/dev/null

# Une livraison complète
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/charger_donnees.sh J1
docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT="$(cat ~/.globaltech_sel)" client bash /workspace/scripts/lancer_pipeline.sh J1 2>/dev/null

# Ce qui s'est passé
docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py 2>/dev/null
ls -t logs/ | head

# Lire une table
docker exec client pyspark --master local[1] 2>/dev/null   # puis spark.read.parquet("/gold/kpi_ca_jour_pays").show()
```
