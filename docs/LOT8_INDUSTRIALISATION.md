# Lot 8 · Industrialisation

Code en modules, configuration externalisée, journalisation, table d'audit des exécutions, tests pytest sur les cas limites et les règles métier, pipeline CI qui lance les tests, simulation de panne d'un DataNode avec fiche d'incident.

| Issue | Livrable | Où le voir |
|---|---|---|
| #10 Code commun et configuration | `src/common/` (configuration, session Spark, journal, audit, squelette des jobs) ; `config/pipeline.yaml` + `config/local.yaml` + `config/cluster.yaml` ; `src/exemple.py` lancé en local et sur le cluster | §1, [`lot8/exemple_local.txt`](lot8/exemple_local.txt), [`lot8/exemple_cluster.txt`](lot8/exemple_cluster.txt) |
| #20 Journalisation et table d'audit | un journal par exécution (`logs/`), une table d'audit (`/audit/executions`) remplie par bronze, silver, gold et streaming ; `scripts/consulter_audit.py` | §2, [`lot8/audit_cluster.txt`](lot8/audit_cluster.txt) |
| #11 Tests pytest et CI | `tests/conftest.py` construit la session Spark avec le code commun ; 53 nouveaux tests (212 au total) ; CI à 3 jobs sur chaque pull request | §3 |
| #15 Panne d'un DataNode | `scripts/simuler_panne_datanode.sh` ; fsck avant, pendant et après ; fiche d'incident | §4, [`lot8/FICHE_INCIDENT_DATANODE.md`](lot8/FICHE_INCIDENT_DATANODE.md) |

## 1. Code commun et configuration externalisée (#10)

### Ce qui change d'une machine à l'autre, et ce qui ne change pas

Aucun chemin, aucune adresse de cluster ni aucun réglage n'est écrit dans le code. La configuration est faite de deux couches :

| Fichier | Contenu | Exemples |
|---|---|---|
| [`config/pipeline.yaml`](../config/pipeline.yaml) | ce qui ne dépend pas de la machine | zones du lac (`/raw`, `/bronze`…, `/audit/executions`), périodes des livraisons J1 à J3, paramètres gold et streaming, fuseau horaire, réglages du benchmark du lot 7 |
| [`config/cluster.yaml`](../config/cluster.yaml) (défaut) | Spark sur YARN, données dans HDFS | `stockage: hdfs://namenode:8020`, `master: yarn`, 16 partitions de shuffle (minimum mesuré au lot 7), journaux dans `/workspace/logs` |
| [`config/local.yaml`](../config/local.yaml) | Spark sur la machine, données sur le disque | `stockage: data` (là où [`data/README.md`](../data/README.md) fait copier l'échantillon du kit), `master: local[*]`, 4 partitions, pas d'interface web ni de History Server |

[`src/common/config.py`](../src/common/config.py) charge `pipeline.yaml`, puis fusionne par-dessus le fichier de l'environnement (fusion récursive : un dictionnaire est complété clé par clé, toute autre valeur est remplacée). Le résultat est un seul dictionnaire, et toutes les zones passent par `chemin(conf, "silver", "produits")`.

| Réglage | Variable | Défaut |
|---|---|---|
| Environnement | `PIPELINE_ENV=local` ou option `--env local` de chaque job | `cluster` |
| Racine des zones, sans modifier les fichiers | `PIPELINE_STOCKAGE=hdfs://namenode:8020/demo_lot8` ou `/tmp/lac` | valeur `stockage` du fichier |
| Dossier de configuration | `PIPELINE_CONFIG_DIR` | `./config`, sinon `/workspace/config` |

Un chemin local relatif devient une URI `file://` absolue. Ce préfixe est indispensable dans le conteneur client : sans lui, Spark cherche le chemin dans HDFS (`fs.defaultFS` de `core-site.xml`). Les erreurs de configuration sont arrêtées au chargement, avec un message qui dit quoi faire : environnement inconnu (avec la liste des environnements disponibles), clé obligatoire absente, zone inconnue, dossier introuvable, fichier qui n'est pas un dictionnaire YAML.

### Session Spark et squelette des jobs

- [`src/common/spark.py`](../src/common/spark.py) construit la session : le master vient de l'environnement, ainsi que les réglages du projet (fuseau Europe/Paris, `partitionOverwriteMode=dynamic`, nombre de partitions de shuffle) et les options propres à l'environnement. Un réglage posé dans le code l'emporte sur `spark-defaults.conf` et sur `spark-submit`. Le même `spark-submit` lance donc le job sur YARN ou en local, selon `PIPELINE_ENV`.
- [`src/common/execution.py`](../src/common/execution.py), `lancer_job(job, jour, corps)`, est le squelette commun de tous les jobs : configuration, journal, session, suivi d'audit, arrêt de la session, code retour non nul si une étape est en écart ou en erreur. Un enchaînement de jobs s'arrête ainsi au premier échec.
- Chaque job expose `lancer(spark, conf, …, suivi)`, qui ne crée ni ne ferme de session. C'est ce qui permet aux tests de l'appeler directement (§3).
- [`scripts/lancer_job.sh`](../scripts/lancer_job.sh) remplace les quatre copies du même code d'empaquetage qu'avaient les lanceurs : archive `src.zip` (une par lancement, pour que deux jobs simultanés ne s'écrasent pas), puis `spark-submit`. `lancer_bronze.sh`, `lancer_silver.sh`, `lancer_gold.sh` et `lancer_streaming.sh` passent par lui ; `lancer_pipeline.sh` enchaîne bronze, silver et gold.

Avant ce lot, le bronze lisait `hdfs://namenode:8020/raw` en dur et n'utilisait ni la configuration, ni la session commune, ni l'audit. Il passe désormais par le même squelette que les autres jobs.

### Script exemple : le même code en local et sur le cluster

[`src/exemple.py`](../src/exemple.py) fait l'inventaire d'une livraison brute (fichiers, lignes et octets de chaque source) et l'écrit dans la zone `exemples`, hors du pipeline. Il montre en 60 lignes le squelette de tout job : configuration, chemins, session, journal, audit. Rien n'y désigne une machine.

```bash
# En local (Spark local, disque) : dans le conteneur, sur un poste avec pyspark, ou dans la CI
docker exec -e PIPELINE_ENV=local client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1
# Sur le cluster (YARN, HDFS)
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1
```

Résultat sur la livraison de démonstration ([`exemple_local.txt`](lot8/exemple_local.txt), [`exemple_cluster.txt`](lot8/exemple_cluster.txt)) : seule la première ligne du journal diffère.

```
local   | environnement local : stockage file:///tmp/lac_lot8, Spark local[*]            (application local-1796588408122)
cluster | environnement cluster : stockage hdfs://namenode:8020/demo_lot8, Spark yarn  (application application_1796578829698_0022)
```

| Source | Fichiers | Lignes | Octets | Local | Cluster |
|---|---:|---:|---:|---|---|
| commandes | 2 | 22 | 1 830 | OK | OK |
| produits | 1 | 10 | 843 | OK | OK |
| clients | 1 | 9 | 1 200 | OK | OK |
| logs_web | 1 | 8 | 903 | OK | OK |
| Job complet | | | | 4,0 s | 6,3 s, plus 6 s de démarrage de l'application YARN |

Les lignes comptent les en-têtes et la ligne vide de la livraison : c'est un inventaire des fichiers bruts, pas un contrôle de contenu (celui du bronze compte 19 commandes).

**Défaut trouvé par le premier lancement local** : `countDistinct(input_file_name())` est refusé par Spark (`AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION`, expression non déterministe dans un agrégat). Le socle a réagi comme prévu : quatre étapes en `ERREUR` avec l'exception dans le journal, une ligne d'audit par étape quand même, code retour 1. Le nom du fichier passe maintenant par une colonne intermédiaire, et deux tests ([`test_pipeline_local.py`](../tests/test_pipeline_local.py)) comparent l'inventaire aux fichiers eux-mêmes et vérifient qu'une livraison absente laisse une trace d'audit sans écrire d'inventaire vide.

## 2. Journalisation et table d'audit (#20)

### Journal

[`src/common/journal.py`](../src/common/journal.py) : chaque job écrit ses messages à l'écran **et** dans un fichier par exécution (`logs/<job>_<AAAAMMJJ-HHMMSS>.log`, dossier fixé par l'environnement).

```
2026-12-06 21:12:03 INFO    silver | commandes : OK en 4.2 s (lues 19, écrites 12, rejetées 6, doublons 1)
```

- **Heure de Paris** (clé `fuseau`), quel que soit le fuseau de la machine. Le conteneur client est en UTC : sans cette précaution, le journal et la table d'audit auraient une heure d'écart.
- Les messages du pipeline vont sur la sortie standard, ceux de Spark sur la sortie d'erreur. `2>/dev/null` masque Spark sans masquer le journal.
- Les modules qui n'ont pas accès au journal du job (contrôle de schéma du bronze et des commandes) écrivent dans `logging.getLogger("pipeline.<nom>")` : même format, même fichier. Les `print` des jobs ont disparu.
- Un dossier de journal impossible à créer ne bloque pas le traitement : un avertissement s'affiche, et le journal continue à l'écran.

### Table d'audit

[`src/common/audit.py`](../src/common/audit.py) : **une ligne par étape** (en pratique une table) de chaque exécution, dans `/audit/executions` (Parquet).

| Colonne | Contenu |
|---|---|
| `app_id` | identifiant de l'application Spark, le même que dans YARN et le History Server : il relie une ligne d'audit aux journaux YARN et au détail des stages |
| `environnement`, `job`, `etape`, `jour` | `cluster`/`local` ; `bronze`, `silver`, `gold`, `streaming`, `exemple` ; table traitée ; livraison (J1…), `toutes` (gold) ou `flux` (streaming) |
| `debut`, `fin`, `duree_s` | horodatages, durée de l'étape |
| `statut` | `OK`, `ECART` (le job a fini mais un contrôle a échoué), `ERREUR` (exception), `ARRET` (Ctrl+C, arrêt normal d'un flux) |
| `lignes_lues`, `lignes_ecrites`, `lignes_rejetees`, `lignes_doublons` | comptes de l'étape (vide = sans objet) |
| `message` | l'exception en cas d'erreur, la raison d'un écart, ou un détail (lignes mal formées en bronze) |
| `journal` | chemin du fichier de journal de l'exécution |

Ce que chaque job y met :

| Job | Une ligne par | Lues | Écrites | Contrôle qui met l'étape en `ECART` |
|---|---|---|---|---|
| bronze | source (4) | lignes des fichiers bruts, hors en-têtes et lignes vides | lignes de la partition bronze du jour | écrites ≠ lues (perte ou ajout) |
| silver | table (4) | lignes bronze du périmètre | lignes propres, plus rejets et doublons | lues ≠ propres + rejets + doublons |
| gold | table écrite (13 : 4 dimensions, la table de faits, 8 indicateurs) | commandes silver (table de faits) | lignes de la table gold | faits ≠ commandes silver |
| streaming | exécution | lignes lues dans le flux | lignes silver capteurs, plus rejets | requête en erreur |

Choix de conception :
- **Une étape en erreur est tracée, puis arrête le job ou non selon qu'elle est bloquante.** Les tables bronze et silver sont non bloquantes : une source manquante n'empêche pas de traiter les autres, mais le job finit en échec. Les dimensions et la table de faits gold sont bloquantes (sans elles, les indicateurs n'ont pas de sens) ; un indicateur en erreur n'empêche pas de calculer les autres.
- **L'audit est écrit même quand le job plante** : le bloc `with Suivi(...)` écrit ses lignes en sortant, exception ou pas. Une erreur hors de toute étape est tracée sous l'étape `(job)`. Si l'écriture de l'audit échoue elle-même, l'erreur est journalisée sans masquer celle du job.
- **Un fichier Parquet par exécution, pas un par étape** : les lignes sont regroupées et écrites en une fois (`coalesce(1)`). Le lot 7 a montré le coût des petits fichiers ; ici, quelques dizaines de fichiers de quelques Ko par mois.
- **Hors de `/silver`** : l'ancienne table `/silver/_audit` (lots 3 à 5, colonnes `n_total`, `n_propres`…) ne couvrait que silver et streaming, sans durée ni lignes écrites. La nouvelle table a sa zone (`init_hdfs.sh` crée `/audit`, quota 1 Go). L'ancienne peut être supprimée.

### Exploiter l'audit

[`scripts/consulter_audit.py`](../scripts/consulter_audit.py), lancé en local ou sur le cluster comme n'importe quel job :

```bash
docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py [--job silver] [--executions 20]
```

Il affiche les dernières exécutions (statut global = le pire de leurs étapes), le détail de la dernière exécution de chaque job, les étapes en écart ou en erreur (avec le message et le fichier de journal), et la durée moyenne, médiane et maximale de chaque étape, pour repérer une dérive.

Sur le cluster, après l'exemple, le pipeline complet ([`pipeline_cluster.txt`](lot8/pipeline_cluster.txt)) et un exemple lancé exprès sur une livraison absente (J2) : extrait de [`audit_cluster.txt`](lot8/audit_cluster.txt).

```
--- 10 dernières exécutions
|debut              |job    |jour  |environnement|statut|etapes|en_echec|duree_s|app_id                        |
|2026-12-06 21:23:01|exemple|J2    |cluster      |ERREUR|5     |5       |0.5    |application_1796578829698_0026|
|2026-12-06 21:22:27|gold   |toutes|cluster      |OK    |13    |0       |15.0   |application_1796578829698_0025|
|2026-12-06 21:22:04|silver |J1    |cluster      |OK    |4     |0       |13.8   |application_1796578829698_0024|
|2026-12-06 21:21:46|bronze |J1    |cluster      |OK    |4     |0       |8.8    |application_1796578829698_0023|
|2026-12-06 21:21:24|exemple|J1    |cluster      |OK    |5     |0       |5.3    |application_1796578829698_0022|

--- Étapes en écart ou en erreur : 5
|debut              |job    |jour|etape    |statut|message                                                    |journal                                    |
|2026-12-06 21:23:01|exemple|J2  |ecriture |ECART |aucune source lue : rien à écrire                          |/workspace/logs/exemple_20261206-212255.log|
|2026-12-06 21:23:01|exemple|J2  |commandes|ERREUR|AnalysisException: [PATH_NOT_FOUND] Path does not exist: hd|/workspace/logs/exemple_20261206-212255.log|
...
```

Les comptes des tables silver sur le cluster (commandes : 19 lues, 12 propres, 6 rejets, 1 doublon) sont ceux qu'attendent les tests en local : même code, mêmes résultats. Les rejets clients, en clair, restent lisibles par `etl` seul (`drwx------`), y compris sous la racine de démonstration : `lancer_silver.sh` lit désormais leur chemin dans la configuration au lieu de `/rejects` en dur. Les durées par étape ne portent que sur les étapes `OK` : une étape en erreur s'arrête tôt et ferait baisser la durée habituelle.

## 3. Tests et CI (#11)

### Tests

`tests/conftest.py` fournit la session Spark locale **en passant par le code des jobs** : `charger_config("local")` puis `creer_session`, réduits à 2 cœurs et 2 partitions. Une fixture remet le journal à zéro après chaque test.

| Fichier | Tests | Ce qui est vérifié |
|---|---:|---|
| [`tests/test_common.py`](../tests/test_common.py) | 34 | configuration : environnement par défaut, par variable, par argument, inconnu ; stockage relatif devenu URI absolue, remplacé par variable ; fusion récursive sans effet de bord ; clés manquantes, zone inconnue, dossier introuvable, YAML invalide. Session : réglages par environnement. Journal : format, fichier, niveau, pas de doublon après deux appels, **heure de Paris en hiver et en été sur une machine en UTC**, dossier impossible. Audit : comptes, statuts OK/ECART/ERREUR/ARRET, étape non bloquante puis suivante, étape bloquante qui arrête le job **mais laisse son audit**, erreur hors étape, un seul fichier par exécution, lien vers le journal |
| [`tests/test_pipeline_local.py`](../tests/test_pipeline_local.py) | 19 | bronze, silver et gold en local sur [`tests/donnees/J1`](../tests/donnees/README.md), une livraison de démonstration de quelques lignes avec des anomalies choisies. **Règles métier** : chaque règle qualité rejette sa ligne avec le bon motif, le doublon garde le statut le plus avancé, `"89,00"`, `France` et le pays vide déduit de l'entrepôt sont normalisés, le client inconnu est gardé et signalé, les courriels sont pseudonymisés, **le prix catalogue est celui de la version en vigueur à la date de commande** (SCD 2). Audit : toutes les étapes OK, comptes attendus pour chaque table, une seule application et un journal par job. Rejeu du bronze sans doublon. Script exemple : inventaire égal aux fichiers, livraison absente tracée sans inventaire vide |

La livraison de démonstration ([`tests/donnees/README.md`](../tests/donnees/README.md)) est synthétique : domaines `.example`, adresses IP réservées à la documentation, téléphones fictifs. Chaque ligne y a un rôle, et les comptes attendus (par exemple commandes : 19 lues = 12 propres + 6 rejets + 1 doublon) sont justifiés ligne par ligne.

Bilan : **212 tests, tous verts** dans le conteneur client (`scripts/lancer_tests.sh`), contre 159 avant ce lot.

### CI ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml))

| Job | Contenu |
|---|---|
| 1 · Vérifications statiques | syntaxe Python, **chargement de la configuration de chaque environnement** (remplace la simple lecture de `conf/pipeline.yaml`), Docker Compose valide, scripts shell sans fin de ligne Windows et syntaxiquement corrects |
| 2 · Tests par couche | une étape pytest par couche (12), rapport JUnit, tableau récapitulatif dans le résumé de l'exécution |
| 3 · Exemple et pipeline en local | **le même code sans cluster** : la livraison de démonstration est déposée dans un lac local, puis `src/exemple.py` et `lancer_pipeline.sh` (bronze, silver, gold) tournent avec `PIPELINE_ENV=local`. Le sel de pseudonymisation est tiré au hasard à chaque exécution : le vrai sel n'est jamais dans la CI. Les journaux et l'audit sont publiés en artefact |

Déclencheurs : toute pull request (avant : seulement celles vers `master`), push sur `master`, `feat/**` et `fix/**`, bouton manuel.

**Défaut trouvé et corrigé** : depuis le lot 3, les quatre étapes silver de la CI (produits SCD 2, clients pseudonymisés, commandes, logs web) cherchaient leurs tests dans `tests/test_*.py`, alors qu'ils sont dans `tests/Silver/`. `hashFiles` ne trouvait rien et ces étapes étaient marquées *skipped* à chaque exécution, sans erreur : 51 tests n'étaient jamais lancés par la CI. Le contrôle « aucun fichier de test oublié » ne regardait que `tests/test_*.py` et ne pouvait pas le voir. Les étapes pointent désormais vers `tests/Silver/`, et le contrôle parcourt tous les sous-dossiers.

## 4. Panne d'un DataNode (#15)

[`scripts/simuler_panne_datanode.sh`](../scripts/simuler_panne_datanode.sh), lancé depuis la machine hôte, coupe brutalement datanode3 (`docker kill`, l'équivalent d'une coupure de courant) sous réplication 3. Il relit à chaque phase les mêmes données de test : un fichier binaire de 300 Mo (3 blocs, empreinte md5) et un jeu Parquet de 6 millions de lignes (job Spark sur YARN, empreinte = somme des `xxhash64`). Le script vérifie aussi son point de départ : il refuse de commencer si la carte des blocs du NameNode est incohérente, et signale des comptes de blocs inégaux entre DataNodes.

### Résultat ([`lot8/panne/journal.txt`](lot8/panne/journal.txt), cluster corrigé)

| Phase | Fichier de 300 Mo | Jeu Parquet (Spark sur YARN) | Lecture du fichier |
|---|---|---|---|
| Référence, 3 DataNodes | md5 `e29d3b2…` | 6 000 000 lignes, empreinte `3531166057782173163` | 1 s |
| Panne, NameNode pas encore averti (T+35 s) | identique | identique | 2 s, 1 s, 2 s |
| Panne, copies de datanode3 retirées (T+656 s) | identique | identique | 2 s |
| Après relance de datanode3 | identique | identique | 1 s |

Les données sont restées lisibles et identiques pendant toute la panne. Le fichier de 64 Mo écrit pendant la panne a 2 copies, puis 3 au retour de datanode3.

### Ce que montre fsck à chaque phase ([`lot8/panne/`](lot8/panne/), `fsck_*.txt` et `rapport_*.txt`)

| Phase | Ce que dit fsck sur `/tmp/lot8_panne` | Lecture |
|---|---|---|
| Avant | `HEALTHY`, 10 blocs, 3,0 copies, 10 blocs avec une copie sur datanode3 | état de référence |
| T+3 s | **identique à avant** : 3 DataNodes, 3,0 copies | le NameNode ne sait encore rien. Il ne déclare un DataNode mort qu'après 2 × `heartbeat.recheck-interval` + 10 × `heartbeat.interval` = 2 × 300 + 10 × 3 = **630 s** ; jusque-là, fsck ne voit pas la panne |
| T+632 s, rapport « mort » | 2 DataNodes, mais 9 blocs comptent encore une copie sur datanode3 | le rapport et la carte des blocs ne sont pas mis à jour en même temps : le NameNode retire les copies d'un nœud mort au passage suivant de sa vérification, toutes les 5 min |
| T+656 s, copies retirées | 10 blocs sous-répliqués, **2,0 copies**, `Missing blocks: 0` | données intactes, redondance dégradée. Le NameNode ne peut pas recréer la 3e copie : avec réplication 3 et 2 DataNodes vivants, il n'existe aucun 3e nœud où la placer |
| Après relance | 3,0 copies, 0 sous-répliqué, **4 s** après le retour de datanode3 | le DataNode revient avec son disque : son rapport de blocs suffit, il n'y a presque rien à copier |

Le réglage « stale » ajouté après l'incident se voit pendant la fenêtre de 630 s : les lectures prennent 1 à 2 s, contre 61 s au premier essai, quand le client tombait d'abord sur datanode3 et attendait la fin du délai de connexion.

### Un incident réel trouvé par la simulation

Le troisième essai de la simulation, sur le cluster d'avant correction, a échoué alors que fsck annonçait `HEALTHY` et 3 copies : avec un seul DataNode arrêté, le fichier de test était illisible et le job Spark en échec. Diagnostic : deux relances de DataNodes par le test du lot 7 avaient échangé leurs adresses IP, et le NameNode, trompé, avait supprimé 1 557 copies réelles sur datanode2 tout en continuant à les compter. Pendant une heure, les données n'ont eu que 2 copies réelles.

**Fiche d'incident complète** (symptôme, hypothèses, preuves, cause, correction, validation, prévention) : [`lot8/FICHE_INCIDENT_DATANODE.md`](lot8/FICHE_INCIDENT_DATANODE.md). Correction : redémarrage du NameNode, qui reconstruit sa carte à partir des copies réelles, puis re-réplication (23 min, aucune donnée perdue). Prévention : adresses IP fixes, DataNodes « stale » évités, relance automatique des DataNodes, contrôle de cohérence dans la simulation, procédure de vérification après une relance.

## 5. Limites

- La démonstration du pipeline complet sur le cluster utilise la livraison de démonstration sous une racine séparée (`PIPELINE_STOCKAGE=hdfs://namenode:8020/demo_lot8`) : l'échantillon du kit v3 n'était pas sur la machine de ce lot. Sur les vraies données, les commandes de l'étape 4 à 7 du README produisent les mêmes lignes d'audit, avec les volumes de J1.
- L'audit est écrit par le driver à la fin du job : si le driver lui-même est tué (manque de mémoire, `kill -9`), l'exécution n'a pas de ligne d'audit. Son journal, écrit au fil de l'eau, garde la trace jusqu'à l'arrêt, et YARN garde l'application.
- Les journaux restent sur la machine qui lance le job (le conteneur client, dossier monté depuis l'hôte). Sur un vrai cluster, on les enverrait vers un stockage central.
- Pas d'ordonnanceur : `lancer_pipeline.sh` enchaîne les jobs et s'arrête au premier échec, mais ne reprend pas automatiquement.

## 6. Reproduire

```bash
docker exec client bash /workspace/scripts/init_hdfs.sh                 # crée /audit si le cluster date d'avant ce lot
docker exec client bash /workspace/scripts/lancer_tests.sh               # 212 tests
docker exec -e PIPELINE_ENV=local client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_job.sh src/exemple.py --jour J1
docker exec client bash /workspace/scripts/lancer_job.sh scripts/consulter_audit.py
bash scripts/simuler_panne_datanode.sh                                   # depuis l'hôte, 12 à 18 min
```

## 7. Correspondance avec la grille

| Attendu | Où |
|---|---|
| Code modulaire | `src/common/` (config, spark, journal, audit, execution, normalisation, qualite) ; chaque job expose `lancer(...)` sans créer de session |
| Configuration externalisée | `config/` à deux couches, `PIPELINE_ENV`, `PIPELINE_STOCKAGE` ; plus aucun chemin en dur |
| Tests pytest sur les cas limites | `test_common.py` (configuration invalide, fuseau, erreurs bloquantes ou non, interruption) ; tests existants des lots 2 à 7 |
| Tests sur les règles métier | `test_pipeline_local.py` (motifs de rejet, doublon, normalisations, pseudonymisation, prix applicable SCD 2) |
| CI qui s'exécute | 3 jobs sur chaque pull request ; les 51 tests silver jamais lancés le sont désormais |
| Journalisation et table d'audit exploitables | journal par exécution à l'heure de Paris ; audit par étape relié à YARN (`app_id`) et au journal ; `consulter_audit.py` |
| Panne de DataNode simulée et documentée, sortie fsck analysée (C13) | `simuler_panne_datanode.sh`, `docs/lot8/panne/`, fiche d'incident |
| Monitoring (C24, C33) | table d'audit, durées par étape, `app_id` vers le History Server |
