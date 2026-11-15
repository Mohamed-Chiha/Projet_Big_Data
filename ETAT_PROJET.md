# Ce que j'ai fait jusqu'ici

Le projet est une usine à données. Les fichiers bruts entrent d'un côté, ils sont rangés, nettoyés, puis transformés en indicateurs :

```
fichiers reçus → /raw → /bronze → /silver → /gold
```

J'ai construit l'usine (le cluster) et j'ai fait entrer les premières données jusqu'au bronze. Le reste du projet part de là.

## 1. Le cadrage (lot 0, à moitié)

J'ai écrit le document de cadrage : architecture, communication entre les nœuds, ressources, modèle en étoile, backlog et planning. Il reste à attribuer les rôles et à créer le Kanban, en réunion avec le groupe.

## 2. Le cluster (lot 1, terminé)

Le cluster tourne sur ma machine Ubuntu, dans 9 conteneurs Docker qui jouent le rôle de 9 ordinateurs.

| Conteneur | Son rôle |
| --- | --- |
| namenode | L'annuaire : il sait où se trouve chaque morceau de fichier |
| datanode1, 2, 3 | Les disques : chaque bloc est stocké en 3 copies |
| resourcemanager | Le chef d'équipe : il donne mémoire et CPU aux jobs |
| nodemanager1, 2 | Les ouvriers : ils font les calculs |
| historyserver | L'historique des jobs Spark |
| client | Le poste de travail : c'est de là qu'on lance les scripts |

Versions : Hadoop 3.3.6, Spark 3.5.1, Java 11.

Tests réussis : la réplication en 3 copies (vérifiée avec `fsck`), un job MapReduce et un job Spark sur YARN. Le cluster a aussi été relancé sous Windows en suivant le guide, ce qui a permis de corriger un bug.

## 3. Le partage avec le groupe

Le cluster tourne dans un compte Linux à part, `bigdata`, sans droits d'administrateur, pour que personne n'accède à mes fichiers personnels. Chacun peut s'y connecter à distance avec Tailscale et SSH. Ce compte lit le dépôt GitHub mais ne peut pas y écrire : on code et on pousse depuis son propre PC, et sur le cluster on fait seulement `git pull`.

## 4. Les dossiers HDFS (lot 2)

Un dossier par étape de l'usine. Chaque script lit un dossier et écrit dans le suivant.

| Dossier | Contenu | Quota |
| --- | --- | --- |
| /raw | Zone de dépôt : les fichiers tels qu'on les reçoit | 15 Go |
| /bronze | Les mêmes données en Parquet, rangées par jour | 15 Go |
| /silver | Les données propres | 15 Go |
| /rejects | Les lignes rejetées, avec leur motif | 3 Go |
| /gold | Le modèle en étoile et les indicateurs | 5 Go |
| /checkpoints | Les points de reprise du streaming | 1 Go |

`/raw` et `/bronze` forment une seule couche : `/raw` sert seulement à recevoir les fichiers, car Spark ne voit pas les fichiers de mon PC.

Les droits : tout appartient à l'utilisateur HDFS `etl`. Seul `etl` peut écrire, les autres lisent. Ces droits protègent les données contre les erreurs des scripts. Les quotas comptent les 3 copies : 15 Go correspondent à environ 5 Go de vraies données.

## 5. Les données en bronze (lot 2, terminé pour J1)

J'ai mis l'échantillon de J1 du kit de la prof dans `/raw/J1`, puis le script `src/bronze/ingestion.py` l'a converti en Parquet dans `/bronze`. Les colonnes sont décrites dans `docs/kit_README.md`.

| Table | Lignes |
| --- | --- |
| commandes | 101 200 |
| produits | 592 |
| clients | 5 127 |
| logs_web | 50 000 |

Le script range chaque jour dans son propre dossier (`/bronze/commandes/ingest_date=J1/`). Le relancer remplace ce dossier au lieu d'ajouter des lignes. Je l'ai lancé deux fois : les comptes n'ont pas bougé, donc le rejeu ne crée pas de doublon.

Les capteurs ne passent pas par ce script : `tools/stream_replay.py` les dépose dans `/raw/capteurs` pour le streaming.

Pour J2 et J3, il suffira de déposer les fichiers dans `/raw/J2` et de relancer le même script avec `--jour J2`.

## Comment lancer un script sur le cluster

```bash
ssh bigdata@100.82.24.101
cd ~/projet-bigdata && git pull
docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/src/<dossier>/<script>.py
```

À ne jamais taper : `docker compose down -v` et `hdfs dfs -rm -r /`. Ces deux commandes effacent toutes les données.
