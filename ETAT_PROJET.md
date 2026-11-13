# État du projet Big Data (mis à jour le 13 novembre 2026)

Rendu final : 30 novembre 2026. Groupe de 4. Mohamed Chiha est l'architecte plateforme (lots 0, 1, 2).

## Environnement

- Machine du cluster : Ubuntu 22.04, 15 Go de RAM, 79 Go de disque libre.
- Le cluster tourne dans le compte Linux `bigdata` (sans sudo, membre du groupe docker), dans `/home/bigdata/projet-bigdata`.
- Le développement se fait dans le compte `mohamed`, dans `~/projet-bigdata`. On ne committe jamais depuis le compte `bigdata` : on y fait seulement `git pull`.
- Dépôt GitHub privé : `Mohamed-Chiha/Projet_Big_Data`. Le compte `bigdata` le lit avec une clé de déploiement en lecture seule.
- Accès à distance des coéquipiers : Tailscale, adresse `100.82.24.101`, puis `ssh bigdata@100.82.24.101`.

## Le cluster (lot 1, terminé)

- Image unique `globaltech/hadoop:1.0` : Java 11, Hadoop 3.3.6, Spark 3.5.1, Python 3.10.
- 9 conteneurs : namenode, datanode1 à 3 (réplication 3), resourcemanager, nodemanager1 et 2 (2,5 Go et 2 vCPU YARN chacun), historyserver, client.
- Interfaces web : 9870 (HDFS), 8088 (YARN), 18080 (historique Spark), 4040 (job en cours).
- Les jobs se lancent depuis le conteneur client, qui voit le projet dans `/workspace` :
  `docker exec -e HADOOP_USER_NAME=etl client spark-submit /workspace/src/...`
- Tests validés : réplication 3 vérifiée avec `fsck`, job MapReduce pi et job Spark pi sur YARN.
- Guide de relance : `docker/GUIDE_CLUSTER.md`, avec une section Windows (WSL2).
- Test de relance sous Windows : environ 30 minutes, dont la majeure partie pour télécharger Hadoop depuis archive.apache.org (lent). Bug trouvé et corrigé : `pull access denied`, réglé avec `pull_policy: never` et `docker compose build` avant `up`. Amélioration possible, non faite : publier l'image sur GHCR.

## HDFS (lot 2, en cours)

Arborescence : `/raw`, `/bronze`, `/silver`, `/rejects`, `/gold`, `/checkpoints`. Tout appartient à l'utilisateur HDFS `etl` (droits 755) : seul `etl` écrit, les autres lisent. Test de refus validé avec `HADOOP_USER_NAME=analyste`.

Quotas d'espace (ils comptent les 3 copies) : raw 15 Go, bronze 15 Go, silver 15 Go, rejects 3 Go, gold 5 Go, checkpoints 1 Go.

Script `src/bronze/ingestion.py` écrit mais pas encore testé : il lit `/raw/<jour>/`, ajoute `ingest_date`, `source_file` et `ingest_ts`, écrit en Parquet partitionné par `ingest_date` avec `partitionOverwriteMode=dynamic` (le rejeu remplace la partition, donc pas de doublon), puis compare les comptes de lignes.

## Données

- Reçues : le kit de la prof (`transactions.csv` 200 000 lignes, `products.csv`, `customers.csv`, `events.jsonl`). Données propres : aucune anomalie, aucune version de produit, pas de skew, un seul lot.
- L'énoncé parle d'un générateur J1, J2, J3 avec logs web, capteurs et anomalies. Question envoyée à la prof : le kit est-il la donnée du projet ? En attendant, on utilise le kit comme J1.

## Organisation du groupe

- Rôles : architecte (Mohamed : lots 1, 2, volet HDFS du 7, panne du 8), batch (lots 3, 4), streaming et performance (lot 5, volet Spark du 7), qualité et delivery (lots 0, 6, 8, 9). Les trois derniers ne sont pas encore attribués.
- Méthode : chacun code en `.py` dans `src/` (notebook seulement pour explorer), teste en local sur un échantillon, pousse sur une branche `lot/tache`, pull request relue, puis `git pull` et exécution sur le cluster.
- Doc de cadrage du lot 0 (architecture, communication entre nœuds, ressources, modèle en étoile, backlog, planning) : https://claude.ai/artifact/5jms2zqUo4mWi1tzfkaUB2

## Prochaines étapes de Mohamed

1. Copier les fichiers du kit dans `/raw/J1`, lancer `ingestion.py` deux fois et noter que les comptes ne doublent pas.
2. Simuler la panne d'un DataNode et rédiger la fiche d'incident.
3. Comparer réplication 3 et erasure coding (politique XOR-2-1).
4. Remplir `docs/test_reproductibilite.md`.

## À ne jamais faire

- `docker compose down -v` dans `/home/bigdata/projet-bigdata/docker` : efface toutes les données HDFS.
- `hdfs dfs -rm -r /` : même résultat.
