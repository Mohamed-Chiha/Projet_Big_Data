# Rapport technique : plateforme Big Data GlobalTech

Prototype de plateforme Hadoop (HDFS, YARN) et Spark qui collecte, nettoie, historise et analyse les données logistiques de GlobalTech Industries, et traite un flux de capteurs. Ce rapport présente l'architecture, les choix techniques avec la mesure ou le calcul qui les justifie, les résultats et les limites.

**Comment lire ce rapport.** Chaque chiffre renvoie à sa source : une sortie brute versionnée (`docs/lot7/`, `docs/lot8/`, `docs/lot9/`), le document du lot, ou un script de vérification. Les mesures portent sur trois jeux, toujours précisés :

| Jeu | Volume | Utilisé pour |
|---|---|---|
| Échantillon J1 du kit v3 | 101 200 commandes, 592 versions de produits, 5 127 clients, 50 000 lignes de logs, 10 783 événements capteurs | pipelines bronze, silver, gold, streaming, lot 6 |
| J1 copié 40 fois | 4 048 000 commandes, 334 Mo de CSV | lot 6 à l'échelle d'une vraie livraison |
| Jeu synthétique du lot 7 | 20 000 000 de commandes, 1,77 Go de CSV, produit chaud à 30 % | benchmark de performance |

Les livraisons J2 et J3 n'ont pas été ingérées : toutes les mesures des pipelines portent sur J1 (voir [Limites](#7-limites-et-suites)).

## Sommaire

1. [Équipe et organisation](#1-équipe-et-organisation)
2. [Architecture](#2-architecture)
3. [Architecte plateforme : cluster, HDFS, bronze, stockage](#3-architecte-plateforme--cluster-hdfs-bronze-stockage)
4. [Data engineer batch : silver et gold](#4-data-engineer-batch--silver-et-gold)
5. [Data engineer streaming et performance : flux, MapReduce, benchmark](#5-data-engineer-streaming-et-performance--flux-mapreduce-benchmark)
6. [Responsable qualité et delivery : industrialisation, panne, documentation](#6-responsable-qualité-et-delivery--industrialisation-panne-documentation)
7. [Limites et suites](#7-limites-et-suites)
8. [Synthèse des résultats](#8-synthèse-des-résultats)
9. [Relecture](#9-relecture)

## 1. Équipe et organisation

Les rôles suivent ceux conseillés par l'énoncé. Le tableau indique qui a principalement porté chaque lot, d'après les issues et l'historique Git ; chaque membre doit pouvoir expliquer l'ensemble.

| Rôle (énoncé) | Lots | Porté par |
|---|---|---|
| Architecte plateforme | 1, 2, volet HDFS du 7 | Mohamed-Chiha (lots 1 et 2), Arch-Tux (volet HDFS du 7) |
| Data engineer batch | 3, 4 | Gauthier-Damien |
| Data engineer streaming et performance | 5, 6, 7 | TAKARROUHT-Hamza (lots 5 et 6), Arch-Tux (lot 7) |
| Responsable qualité et delivery | 0, 8, 9 | Mohamed-Chiha et Gauthier-Damien (lot 0), Arch-Tux (lots 8 et 9) |

**Organisation en relais.** Il n'y a pas de serveur partagé. Chaque membre reconstruit toute la plateforme sur sa machine à partir de Git et du kit, termine son lot, ouvre une pull request ; le suivant fait `git pull` et relance toutes les étapes. Une étape qui échoue chez le suivant est un bug de reproductibilité, corrigé par le précédent. Ce relais a remplacé le cluster partagé prévu au départ sur la machine d'un membre : il teste la reproductibilité à chaque passage de main.

**Suivi.** Le backlog est dans les issues GitHub (#5 à #27) : une issue par livrable, avec ses critères de fin, des étiquettes par lot et quatre jalons J1 à J4. Les messages de commit commencent par `OK:` ou `FIX:`.

## 2. Architecture

### 2.1 Schéma d'architecture

```mermaid
flowchart TB
  subgraph hote["Machine hôte : Docker, 16 Go de RAM"]
    direction TB
    kit[("Kit : livraisons J1, J2, J3<br>data/raw/")]
    git[("Dépôt Git<br>code, configuration, tests")]
    subgraph reseau["Réseau Docker hadoop, 172.28.0.0/24, adresses fixes"]
      direction LR
      client["client .40<br>spark-submit, hdfs, yarn<br>dépôt monté dans /workspace"]
      subgraph hdfs["HDFS : stockage"]
        nn["namenode .10<br>annuaire des blocs<br>:9870"]
        dn["datanode1, 2, 3<br>.11 à .13<br>blocs, 3 copies"]
      end
      subgraph yarn["YARN : calcul"]
        rm["resourcemanager .20<br>:8088"]
        nm["nodemanager1, 2<br>.21 et .22<br>2 560 Mo, 2 cœurs chacun"]
      end
      hs["historyserver .30<br>historique Spark<br>:18080"]
    end
  end
  kit -->|1 charger_donnees.sh| client
  git -.->|code zippé à chaque job| client
  client -->|2 spark-submit| rm
  rm -->|3 alloue les conteneurs| nm
  nm <-->|4 lit et écrit les zones| dn
  client -->|métadonnées| nn
  nn ---|battements de cœur, rapports de blocs| dn
  nm -.->|journaux d'événements /spark-logs| hs
```

| Élément du schéma | Signification |
|---|---|
| Boîte | un conteneur Docker ; `.10` est la fin de son adresse IP fixe, `:9870` le port de son interface web publié sur l'hôte |
| Cylindre | des données hors du cluster (fichiers du kit, dépôt Git) |
| Flèche pleine numérotée | le chemin d'un job : 1 les fichiers bruts entrent dans HDFS, 2 le job est soumis à YARN, 3 YARN lance le pilote et les exécuteurs Spark sur les NodeManagers, 4 les exécuteurs lisent et écrivent les tables dans HDFS |
| Flèche pointillée | un flux technique : le code part du dépôt avec chaque job ; les journaux Spark vont au History Server |
| Trait plein | une liaison permanente : les DataNodes signalent leur état et leurs blocs au NameNode |

### 2.2 Les couches de données

```mermaid
flowchart LR
  raw[("/raw<br>fichiers du kit")] -->|bronze| bronze[("/bronze<br>texte brut, sans perte,<br>partition par livraison")]
  bronze -->|silver| silver[("/silver<br>typé, contrôlé, dédupliqué,<br>SCD2, pseudonymisé")]
  bronze -->|silver| rejects[("/rejects<br>valeurs brutes + motif")]
  silver -->|gold| gold[("/gold<br>modèle en étoile,<br>8 indicateurs")]
  landing[("/landing<br>capteurs, 1 fichier / 5 s")] -->|streaming| silver
  landing -->|streaming| rejects
  landing -->|streaming| gold
  bronze & silver & gold -.->|une ligne par étape| audit[("/audit<br>table d'audit")]
```

| Couche | Rôle | Écriture | Rejeu |
|---|---|---|---|
| `/raw` | réception des fichiers d'une livraison | `hdfs dfs -put -f` | remplace les fichiers |
| `/bronze` | conserver les données brutes, sans perte | Parquet, tout en texte, partition `ingest_date` | remplace la partition de la livraison |
| `/silver` | données fiables et historisées | Parquet typé | partition remplacée (commandes, logs) ou recalcul complet (produits, clients) |
| `/rejects` | tracer ce qui est écarté | valeurs brutes + `motif_rejet` | comme le silver |
| `/gold` | données prêtes pour l'analyse | modèle en étoile et indicateurs | recalcul complet depuis le silver |
| `/landing`, `/checkpoints` | flux capteurs et état du streaming | fichiers JSON ; état Spark | reprise depuis le checkpoint |

Chaque table et chaque colonne sont décrites dans le [dictionnaire de données](DICTIONNAIRE_DONNEES.md), vérifié contre les tables réellement produites à chaque exécution de la CI.

### 2.3 Décisions d'architecture

| Décision | Alternative écartée | Justification | Preuve |
|---|---|---|---|
| Cluster Docker Compose, une image maison pour les 9 conteneurs | images `bitnami` | plus publiées depuis septembre 2025 ; une image unique construite depuis les archives Apache fixe les versions du cours (Hadoop 3.3.6, Spark 3.5.1, Java 11) | `docker/Dockerfile` |
| Spark sur YARN, mode client | Spark standalone du kit | exigence de l'énoncé ; YARN partage la mémoire entre jobs et garde les journaux | [relance_cluster.txt](lot9/relance_cluster.txt) |
| Parquet partout après `/raw` | CSV | sur l'indicateur du benchmark : ×5,9 plus rapide que la version naïve, 15 fois moins d'octets lus qu'un CSV au schéma explicite | [benchmark](lot7/benchmark.md) |
| Bronze tout en texte, schéma lu dans l'en-tête | typage dès l'ingestion | aucune valeur perdue ; une colonne nouvelle arrive sans changer le code | 101 200 lignes lues = 101 200 écrites ([§ 3.3](#33-ingestion-bronze)) |
| Une partition par livraison (`ingest_date = J1`) | partition par date du jour | la livraison est l'unité de rejeu ; un rejeu remplace exactement sa partition | test `test_rejouer_le_bronze_ne_cree_pas_de_doublon` |
| Recalcul complet du gold | gold incrémental | quelques secondes sur J1 ; le gold reflète toujours tout le silver, sans risque de dérive | [§ 4.4](#44-gold--modèle-en-étoile-et-indicateurs) |
| Réplication 3 partout | erasure coding XOR-2-1 | sur 3 DataNodes, XOR-2-1 divise le disque par 2 mais ne tolère qu'une panne au lieu de deux | [§ 3.5](#35-réplication-3-contre-erasure-coding) |
| Adresses IP fixes | adresses attribuées par Docker | une inversion d'adresses entre DataNodes a désynchronisé la carte des blocs (incident du lot 8) | [fiche d'incident](lot8/FICHE_INCIDENT_DATANODE.md) |
| Configuration dans `config/*.yaml` | valeurs dans le code | le même script tourne en local et sur le cluster ; seuils et périodes modifiables sans code | [§ 6.1](#61-code-modulaire-et-configuration-externalisée) |

## 3. Architecte plateforme : cluster, HDFS, bronze, stockage

Lots 1 et 2, volet HDFS du lot 7.

### 3.1 Cluster reproductible

Neuf conteneurs (schéma du § 2.1) issus d'une seule image `globaltech/hadoop:1.0` : `entrypoint.sh` choisit le rôle de chacun. Le NameNode n'est formaté qu'au premier démarrage ; les données HDFS vivent dans quatre volumes Docker nommés, que `docker compose down` conserve.

**Relance mesurée** ([docs/lot9/relance_cluster.txt](lot9/relance_cluster.txt)), image déjà construite, sur un Mac de 8 cœurs et 16 Go (Docker : 8 CPU, 7,8 Go) :

| Étape | Temps depuis le début |
|---|---:|
| `docker compose down` terminé | 12 s |
| `docker compose up -d` terminé, 9 conteneurs démarrés | 14 s |
| YARN prêt, 2 NodeManagers `RUNNING` | 21 s |
| HDFS prêt, hors safe mode, 3 DataNodes vivants | 50 s |
| Premier job Spark sur YARN terminé (`pi.py`) | **60 s** |

L'objectif de l'énoncé (relance en moins de 10 minutes) est tenu avec une large marge, hors premier build : celui-ci télécharge Hadoop (environ 696 Mio) et Spark et prend environ 30 minutes, une seule fois par machine. Après la relance, les trois DataNodes déclarent le même nombre de blocs (103) et `fsck` est `HEALTHY`.

**Dimensionnement.** Les limites mémoire des conteneurs totalisent 12 Gio (NameNode 1 Go, DataNodes 640 Mo, ResourceManager 1 Go, NodeManagers 3 Go, History Server 640 Mo, client 1,5 Go), pour une machine de 16 Go. Pics mesurés pendant un pipeline bronze, silver, gold sur YARN ([docs/lot9/memoire_conteneurs.txt](lot9/memoire_conteneurs.txt)) :

| Conteneur | Pic | Limite | Part |
|---|---:|---:|---:|
| namenode | 182 Mo | 1 024 Mo | 18 % |
| datanodes (le plus haut) | 164 Mo | 640 Mo | 26 % |
| resourcemanager | 225 Mo | 1 024 Mo | 22 % |
| nodemanager1 (pilote + exécuteur) | 977 Mo | 3 072 Mo | 32 % |
| client (pilote Spark) | 648 Mo | 1 536 Mo | 42 % |
| total des pics, 9 conteneurs | 3 368 Mo | 12 288 Mo | 27 % |

Les services Hadoop eux-mêmes restent sous 30 % de leur limite. La marge sert aux exécuteurs Spark, dont la mémoire croît avec le volume traité. Les NodeManagers déclarent 2 560 Mo chacun à YARN, 512 Mo sous leur limite de conteneur (mémoire propre du NodeManager). Calcul de la place d'un job Spark (`spark-defaults.conf`) : pilote YARN 512 Mo + 384 Mo de marge, arrondi à 1 024 Mo ; deux exécuteurs de 768 Mo + 384 Mo, arrondis à 1 280 Mo ; soit 3 584 Mo sur 5 120. **Un seul job Spark tourne à la fois** : un second n'obtiendrait aucun exécuteur. Le [runbook](RUNBOOK.md#55-un-job-reste-bloqué-sans-ressources) en fait une règle d'exploitation.

### 3.2 Arborescence HDFS, droits et quotas

Un dossier par couche, créés par `scripts/init_hdfs.sh`, idempotent :

| Zone | Droits | Quota d'espace |
|---|---|---:|
| `/raw`, `/bronze`, `/silver` | `etl:hadoop`, 755 | 15 Go chacun |
| `/rejects` (`clients`, `clients_doublons`, `logs_web` en 700) | `etl:hadoop`, 755 | 3 Go |
| `/gold` | `etl:hadoop`, 755 | 5 Go |
| `/checkpoints` | `etl:hadoop`, 755 | 10 Go |
| `/landing` | `etl:hadoop`, 755 | 2 Go |
| `/audit` | `etl:hadoop`, 755 | 1 Go |

- **Droits** : seul l'utilisateur technique `etl` écrit ; tout le monde lit. Mesure ([docs/lot9/droits_hdfs.txt](lot9/droits_hdfs.txt)) : un utilisateur `analyste` reçoit `Permission denied … access=WRITE` sur les quatre zones, lit `/bronze`, et ne peut pas lister `/rejects/clients`. Les rejets clients (nom, e-mail, téléphone) et logs web (adresse IP) gardent des données personnelles en clair : leurs dossiers sont en 700.
- **Quotas** : ils comptent les 3 copies, donc 15 Go de quota correspondent à 5 Go de données. Une livraison réelle de 4 M de commandes pèse environ 340 Mo en CSV ([lot 6](LOT6_MAPREDUCE_SPARK.md)) : trois livraisons font environ 1 Go, 3 Go avec les copies, sous le quota de `/raw`. Le quota de `/checkpoints` a été mesuré : avec 1 Go, le streaming échouait (`DSQuotaExceededException`) alors que l'état réel pesait 552 Ko, parce que HDFS réserve un bloc complet de 128 Mo × 3 copies pour chaque fichier en cours d'écriture, et que l'état écrit trois fichiers à la fois (3 × 384 Mo = 1,13 Go réservés). Il est passé à 10 Go.

### 3.3 Ingestion bronze

Le bronze ([src/bronze/ingestion.py](../src/bronze/ingestion.py)) copie chaque livraison en Parquet sans rien transformer :

- **Schéma explicite, tout en texte**, construit à partir de l'en-tête du fichier : aucune conversion ne peut perdre une valeur.
- **Lignes mal formées gardées** dans `_corrupt_record`. Le profilage de J1 a trouvé 56 lignes au mauvais nombre de champs : 13 à 12 champs, 26 tronquées, 17 au séparateur `;`. En mode CSV par défaut, Spark les aurait perdues ou tronquées sans le signaler ([GUIDE_LOT3_SILVER.md](GUIDE_LOT3_SILVER.md)).
- **Contrôle sans perte** à chaque exécution : lignes des fichiers bruts, moins un en-tête par fichier et les lignes vides, égales aux lignes écrites. Sur J1 : 101 200 = 101 200 commandes, 592 produits, 5 127 clients, 50 000 lignes de logs.
- **Rejeu sans doublon** : écriture `overwrite` partitionnée par `ingest_date` avec `partitionOverwriteMode=dynamic` : relancer J1 ne remplace que la partition J1. Un test l'automatise.
- **Partition par livraison** plutôt que par date du jour : le kit garantit qu'une livraison relivrée est identique, et c'est elle qu'on rejoue. L'horodatage réel de l'ingestion est dans `ingest_ts`.
- **Changement de schéma** : une colonne nouvelle dans une livraison arrive en bronze sans modification du code ; le job journalise les colonnes apparues ou disparues, et le silver celles qu'il ne traite pas encore. Des parts d'une même livraison aux en-têtes différents arrêtent le job.

### 3.4 Choix d'une seule image et d'un réseau à adresses fixes

Les adresses fixes viennent de l'incident du lot 8 ([§ 6.4](#64-panne-dun-datanode-et-incident-réel)) : à la relance de deux DataNodes dans l'ordre inverse, Docker leur avait échangé leurs adresses, et le NameNode, qui identifie un DataNode par son identifiant et par son adresse, a mélangé leurs blocs. Depuis, chaque conteneur a son adresse dans `172.28.0.0/24` ; la séquence fautive rejouée deux fois ne change plus rien ([validation](lot8/incident/validation_ip_fixes.txt)).

### 3.5 Réplication 3 contre erasure coding

Mesuré au lot 7 sur les mêmes fichiers ([LOT7_PERFORMANCE.md § 5](LOT7_PERFORMANCE.md#5-réplication-3-contre-erasure-coding), sorties dans [docs/lot7/ec/](lot7/ec/)) :

| | Réplication 3 | XOR-2-1 |
|---|---:|---:|
| Disque pour 420 Mo de Parquet (16 gros fichiers) | 1 259,9 Mo (×3,00) | 631,9 Mo (×1,50) |
| Disque pour 370 Mo de Parquet (192 petits fichiers) | 1 109,2 Mo (×3,00) | 561,7 Mo (×1,52) |
| Lecture avec 1 DataNode arrêté | lisible, contenu identique | lisible, contenu identique |
| Lecture avec 2 DataNodes arrêtés | lisible, contenu identique | **illisible** |
| Lecture complète, cluster sain | 2,89 s | 2,60 s |

- Avec 3 DataNodes, seule XOR-2-1 est possible : RS-6-3, la politique de production, est refusée à l'écriture (« could only be written to 3 of the 6 required nodes »).
- `fsck` montre la différence de structure : un bloc et trois copies identiques en réplication ; un groupe de trois blocs internes (deux de données, un de parité), chacun sur un DataNode, en erasure coding.
- **Coût** : pour 100 To utiles, 300 To de disque en réplication 3 contre 150 To en RS-6-3, qui tolère en plus 3 pannes. En contrepartie : 9 DataNodes au minimum, du CPU à l'écriture et aux lectures dégradées, plus de localité des données, et pas d'`append` ni de `hflush`.
- **Décision** : réplication 3 sur notre cluster. XOR-2-1 diviserait le disque par 2 mais ne tolérerait qu'une panne au lieu de deux ; pour des données brutes qu'on ne peut pas régénérer, la tolérance passe avant le disque. Sur un cluster de production, la recommandation est RS-6-3 pour `/raw` et les anciennes partitions du bronze (écrites une fois, rarement relues), réplication 3 pour `/silver`, `/gold` (relus en permanence), `/landing` et `/checkpoints` (écritures au fil de l'eau).

### 3.6 Limites du volet plateforme

- La relance a été chronométrée par l'équipe, pas encore par un tiers extérieur ; le premier build reste long (30 minutes).
- HDFS est en authentification simple : `HADOOP_USER_NAME` se choisit librement. Les droits protègent des erreurs de scripts, pas d'un utilisateur malveillant ; il faudrait Kerberos en production.
- Les quotas autres que celui des checkpoints découlent d'un calcul (facteur 3, volume d'une livraison), pas d'une mesure de remplissage sur plusieurs livraisons.
- Les 3 DataNodes sont dans un seul rack, sur une seule machine : la tolérance aux pannes est démontrée pour un DataNode, pas pour un disque ou une machine.

## 4. Data engineer batch : silver et gold

Lots 3 et 4.

### 4.1 Contrôles qualité en un seul passage

Toutes les règles d'une table sont évaluées dans **une seule projection** ([src/common/qualite.py](../src/common/qualite.py)) : chaque ligne reçoit le tableau de ses motifs de rejet (`array_compact` d'expressions `when`), puis une ligne sans motif est valide, une ligne avec au moins un motif part dans les rejets avec tous ses motifs. Spark lit le bronze une fois ; le résultat est mis en cache (`persist`) parce qu'il sert deux fois, aux valides et aux rejets. Les rejets gardent toutes les valeurs brutes, pour être corrigés et rejoués.

**Égalité vérifiée à chaque exécution**, avec l'étape d'audit en `ECART` sinon. Sur J1 :

| Table | Bronze | Propres | Rejets | Doublons |
|---|---:|---:|---:|---:|
| commandes | 101 200 | 98 181 | 1 841 | 1 178 |
| produits | 592 | 581 versions | 2 | 9 |
| clients | 5 127 | 5 000 | 0 | 127 |
| logs web | 50 000 | 49 809 | 191 | — |

Le lot 6 recoupe les commandes par un calcul indépendant (Hadoop Streaming, sans dédoublonnage) : 99 359 lignes valides = 98 181 + 1 178, et 99 359 + 1 841 = 101 200 ([LOT6_MAPREDUCE_SPARK.md](LOT6_MAPREDUCE_SPARK.md)).

**Rejets des commandes de J1 par motif** (profilage, [GUIDE_LOT3_SILVER.md](GUIDE_LOT3_SILVER.md)) : 508 hors période (490 en décembre 2025, 18 en 2030), 413 quantités invalides, 330 clients manquants, 255 prix invalides (195 vides, 60 négatifs), 216 identifiants produit invalides, 63 horodatages illisibles, 56 lignes mal formées. Aucune ligne n'a plusieurs motifs. Environ 700 valeurs sont corrigées au lieu d'être rejetées : 217 horodatages dans un autre format (quatre formats reconnus, dont l'epoch en millisecondes), environ 400 pays écrits autrement (`France`, `FRA`…), 108 pays manquants déduits de l'entrepôt (`WH-FR-01`), 113 statuts en minuscules.

### 4.2 Déduplication et référentiels

- **Commandes** : 1 178 doublons dans J1, dont 1 000 exacts et 199 `order_id` à statuts différents. La source ne donne pas l'heure de mise à jour d'un statut ; nous gardons le statut **le plus avancé** dans le cycle de vie (`RETURNED` > `CANCELLED` > `COMPLETED` > `SHIPPED`). C'est une hypothèse métier, écrite dans le code et ici.
- **Produits** : même produit et même date de version extraits deux fois, l'extraction la plus récente gagne (9 doublons).
- **Clients** : une ligne par client, la mise à jour la plus récente ; e-mail mis en minuscules et sans espaces **avant** la déduplication, sinon 44 doublons à la casse près passaient.
- **Orphelins signalés, pas rejetés** : 51 commandes ont un produit inconnu du référentiel, 195 un client inconnu. Un référentiel peut arriver dans une livraison suivante (dimension arrivée en retard) ; les colonnes `fk_produit_ok` et `fk_client_ok` les marquent, et le gold les rattache au membre « inconnu ».
- **Clé déséquilibrée** : le produit P00042 porte 25 % des commandes de J1 (25 286 lignes contre une médiane de 79 par produit, ratio 320). Les jointures avec les référentiels, petits, se font donc par **broadcast** : aucun shuffle sur la clé chaude. Le lot 7 mesure ce choix : le broadcast fait gagner ×1,6 à la version optimisée ([§ 5.3](#53-performance--version-naïve-contre-version-optimisée)).

### 4.3 Historique des produits (SCD type 2) et pseudonymisation

**SCD type 2.** `/silver/produits` garde une ligne par version : `valid_from` (date de la version), `valid_to` (début de la suivante, exclu), `is_current`, `version`, et une clé de substitution `product_sk = xxhash64(product_id, valid_from)`, stable d'un recalcul à l'autre. Sur J1 : 581 versions pour 500 produits (413 à une version, 82 à deux, 5 à trois) ; par exemple P00042 vaut 49,22 € à partir du 1er octobre 2025, puis 43,62 € à partir du 9 janvier 2026. La table est recalculée à partir de toutes les livraisons reçues : J2 et J3 ne livrant que les nouvelles versions, le recalcul ferme la version précédente sans logique de mise à jour. Le volume (moins de 600 lignes) rend ce recalcul négligeable.

**Pourquoi la SCD2 compte** : la table de faits joint chaque commande à la version en vigueur à sa date (`valid_from ≤ order_date < valid_to`). Contrôle de `verifier_gold.py` : **0** ligne facturée au-dessus du prix catalogue applicable, contre environ **7 012** si l'on prenait le prix courant. Sans historique, l'indicateur de remise serait faux sur ces lignes.

**Pseudonymisation** (RGPD : minimisation et pseudonymisation) :

- prénom, nom et téléphone du contact ne sont pas repris en silver ;
- l'e-mail devient `email_hash = SHA-256(sel + e-mail)`, avec son domaine et un indicateur de validité ;
- l'adresse IP des logs devient `ip_hash = SHA-256(sel + IP)`.

Le sel empêche de retrouver un e-mail en hachant une liste d'adresses connues ; l'empreinte reste identique d'une exécution à l'autre, ce qui permet encore de relier les lignes d'un même contact et de dédupliquer. Le sel est passé par la variable `PSEUDO_SALT`, jamais versionné. `customer_id` est gardé : c'est déjà un identifiant interne, sans donnée personnelle. Il s'agit d'une pseudonymisation, pas d'une anonymisation : avec le sel, on peut refaire le lien.

### 4.4 Gold : modèle en étoile et indicateurs

Une table de faits `fait_ventes` (une ligne par commande, partitionnée par mois) et quatre dimensions : `dim_date` (457 jours), `dim_produit` (versions SCD2 plus le membre « Produit inconnu », `product_sk = -1`), `dim_client`, `dim_pays` ([dictionnaire](DICTIONNAIRE_DONNEES.md#gold)). Le gold est recalculé en entier depuis le silver à chaque exécution : 13 tables en 14,5 s sur la livraison de démonstration, essentiellement en frais fixes.

| # | Indicateur | Technique | Valeur de référence sur J1 |
|---:|---|---|---|
| 1 | CA, commandes, panier moyen par jour et pays | agrégation | CA total hors annulées 110 805 798,08 € ; France 32 261 777,28 € |
| 2 | Top 5 produits par pays | fenêtre `row_number` par pays | France : P00042, P00038, P00002, P00001, P00021 |
| 3 | Moyenne mobile du CA sur 7 jours | fenêtre glissante sur un calendrier complet | 3 691 922,56 € au 7 janvier ; vide les 6 premiers jours |
| 4 | Remise par famille | prix facturé contre prix catalogue **à la date de commande** (SCD2) | Câblage 1,20 %, Sécurité 0,92 % |
| 5 | Taux d'annulation et de retour par canal | agrégation | annulation web 5,03 % |
| 6 | CA par segment | jointure broadcast | clients inconnus : 210 481,98 € |
| 7 | Erreurs 404 et 500 par jour | agrégation des logs | 22 erreurs 500 le 7 janvier |
| 8 | Détection d'incidents par heure | z-score du taux de 5xx **et** du temps de réponse > 3, au moins 5 erreurs | un incident : le 7 janvier 2026 à 14 h |

Les valeurs de référence sont les contrôles codés dans `scripts/verifier_gold.py` et `verifier_silver.py`, établis sur J1 ; les deux scripts affichent `[OK]` ou `[KO]` par contrôle.

- La moyenne mobile s'appuie sur tous les jours du calendrier, même sans vente : sinon une fenêtre de 7 lignes ne couvre pas 7 jours.
- La fenêtre sans partition de l'indicateur 3 rapatrie tout sur une partition : acceptable pour une ligne par jour, à éviter sur un grand volume.
- Le partitionnement mensuel de la table de faits est justifié au lot 7 : sur une requête d'un trimestre, il ne lit que 3 dossiers sur 12 et fait gagner ×1,4.

### 4.5 Limites du volet batch

- Aucune sortie complète de `verifier_silver.py` ni de `verifier_gold.py` sur J1 n'est versionnée : les valeurs du § 4.4 sont les valeurs de référence des scripts, pas une exécution archivée.
- Les doublons de commandes **entre** livraisons (un `order_id` de J1 relivré dans J2) ne sont pas traités : la décision demandait de mesurer le cas sur J2, jamais reçu.
- Le changement de schéma est géré par le code et couvert par des tests, mais n'a pas été démontré sur une vraie livraison.
- Seuils non mesurés : quantité atypique au-delà de 200, z-score de 3, minimum de 5 erreurs.
- Le sel passe dans le plan d'exécution (`F.lit`), visible dans le History Server ; en production, il viendrait d'un coffre de secrets.

## 5. Data engineer streaming et performance : flux, MapReduce, benchmark

Lots 5, 6 et 7.

### 5.1 Streaming capteurs

Spark Structured Streaming lit les fichiers JSON déposés dans `/landing/capteurs` par `tools/stream_replay.py` (un fichier toutes les 5 s, dépôt atomique). Trois requêtes, chacune avec son checkpoint : `rejets`, `evenements` (silver et alertes), `fenetres` (agrégats par minute) ([LOT5_STREAMING.md](LOT5_STREAMING.md)).

**Anomalies de J1** (120 fichiers, 10 783 lignes) : 27 lignes JSON coupées, 52 valeurs nulles, 7 valeurs à -999, 22 valeurs en texte (gardées), 201 événements reçus deux fois, retard jusqu'à 299,6 s entre la mesure et l'arrivée du fichier.

| Choix | Justification |
|---|---|
| Watermark de 6 minutes | retard maximal mesuré (300 s) + 1 minute de marge. Plus court, des mesures seraient perdues ; plus long, l'état grossit et les fenêtres sortent plus tard |
| Déduplication sur `(event_id, event_time)` | avec `event_time` dans la clé, Spark peut purger l'état une fois le watermark passé ; sur `event_id` seul, l'état grossirait sans fin |
| Fenêtres d'une minute en mode append | une fenêtre n'est écrite qu'une fois close : ses chiffres sont définitifs |
| Moyenne calculée en décimal | en `double`, 12 fenêtres sur 540 différaient du calcul batch selon l'ordre d'arrivée des mesures |
| Écriture `foreachBatch` dans la partition `batch_id`, en overwrite | si le job s'arrête entre l'écriture et le commit du checkpoint, Spark rejoue le même `batch_id` et remplace la partition : écriture idempotente |

**Résultats sur J1, sur YARN** : 10 783 lignes = 10 496 événements uniques + 86 rejets (27 + 52 + 7) + 201 doublons ; 0 événement tardif ignoré ; 60 alertes ; 540 fenêtres, identiques au recalcul batch de `verifier_streaming.py`.

**Reprise après arrêt** (`prouver_reprise_streaming.sh`) : 60 premiers fichiers traités (5 334 lignes), commit du micro-lot 9 effacé pour simuler un arrêt brutal, relance : 548 lignes rejouées, **160 fichiers Parquet en silver avant comme après** le rejeu, puis les 60 fichiers suivants (5 449 lignes). Tous les contrôles restent bons.

### 5.2 MapReduce contre Spark

Le même calcul (chiffre d'affaires par pays, avec un compteur par type de ligne invalide) en Hadoop Streaming (mapper et reducer Python) et en Spark ([LOT6_MAPREDUCE_SPARK.md](LOT6_MAPREDUCE_SPARK.md)). Les compteurs sont identiques des deux côtés (101 200 lignes lues, 99 359 valides, 5 032 annulées, 1 841 rejets).

| | MapReduce | Spark, CSV brut | Spark, Parquet bronze |
|---|---:|---:|---:|
| Durée, J1 (101 200 lignes, 8,8 Mo) | 15 à 17 s | 18 à 24 s | 17 à 18 s |
| Durée, J1 × 40 (4 048 000 lignes, 334 Mo) | 145,8 s | 27,1 s | 24,1 s |
| Octets lus, J1 × 40 | 350 Mo | 350 Mo | 73 Mo |
| Code du calcul | mapper de 149 lignes + reducer de 22 | une dizaine de lignes | idem |

- **Petit volume** : MapReduce n'est pas plus lent ; le démarrage des conteneurs YARN domine.
- **À l'échelle d'une livraison**, Spark est 5 à 6 fois plus rapide : MapReduce lance 120 tâches de map (une JVM et un processus Python par fichier de 2,8 Mo) et écrit sur disque entre map et reduce ; Spark regroupe les fichiers en partitions de 128 Mo et garde les données en mémoire. Le Parquet lit 5 fois moins d'octets, grâce à la lecture des seules colonnes utiles.
- **Code** : le mapper réécrit en Python pur les règles du silver, qu'il faut maintenir deux fois ; Spark les réutilise telles quelles. Le combiner (somme, associative) ramène 3,77 M de sorties de map à 1 200 lignes échangées.
- **Atouts de MapReduce** : pas de mémoire d'exécuteur à régler, relance tâche par tâche, compteurs intégrés à YARN.

### 5.3 Performance : version naïve contre version optimisée

Un même indicateur (top 5 des produits par pays sur un trimestre, au prix catalogue en vigueur à la date de commande), mesuré 3 fois par scénario sur 20 M de commandes, résultat identique vérifié à chaque exécution ([LOT7_PERFORMANCE.md](LOT7_PERFORMANCE.md), [tableau complet](lot7/benchmark.md)) :

| | Version naïve | Version optimisée | Gain |
|---|---:|---:|---:|
| Durée (médiane) | 33,1 s | 1,9 s | ×17,9 |
| Octets lus | 3 545 Mo | 21,6 Mo | ÷164 |
| Stockage du jeu | 1 772 Mo (CSV) | 229 Mo (Parquet zstd par mois) | ÷7,7 |

**Leviers classés par impact**, mesurés en retirant chacun de la version optimisée :

| Rang | Levier | Apport | Mesure qui le justifie |
|---:|---|---:|---|
| 1 | Format Parquet | ×7,1 | le CSV oblige à lire et analyser 1,7 Go de texte ; Parquet ne lit que 6 colonnes sur 11 |
| 2 | Broadcast de la table de versions | ×1,6 | supprime le shuffle des 4,7 M de lignes de la jointure, donc la partition chaude |
| 3 | Partitionnement par mois | ×1,4 | un trimestre = 3 dossiers lus sur 12 (21,6 Mo lus au lieu de 106 Mo) |
| 4 | AQE | ≈ 1 | redondant avec les 16 partitions de shuffle |
| 5 | 16 partitions de shuffle | ≈ 1 | idem ; seul face aux 200 par défaut sans AQE, ×2,0 |
| 6 | Compression zstd | coûte 0,17 s | choisie pour le stockage : −18 % contre snappy |

- **Nombre de partitions justifié par un balayage** : 2, 4, 8, 16, 32, 64, 200 partitions ; 16 est le plus rapide (3,0 s contre 4,8 s à 200), à égalité avec AQE qui regroupe seul les 200 partitions. D'où `shuffle_partitions: 16` dans `config/cluster.yaml`, avec AQE gardé en filet de sécurité.
- **Skew diagnostiqué** : P00042 porte 30 % des lignes ; ratio max/médiane de 365 par clé et de 99,5 par partition à 200 partitions. **Deux méthodes comparées** :
  - le broadcast de la table de versions (866 lignes) supprime le shuffle de la jointure : −32 % ;
  - le salage répartit les 4 clés chaudes sur 64 sous-clés : le ratio par partition tombe de 99,5 à 5,3, mais le calcul coûte 14 % de plus. Avec 2 cœurs, la tâche chaude se déroulait déjà pendant que l'autre cœur traitait les autres partitions ; le salage ajoute la duplication des versions et du shuffle. Il reste la méthode à connaître quand les deux côtés de la jointure sont gros.
  - AQE ne découpe pas la partition chaude par défaut : l'agrégat qui suit réutilise le partitionnement par produit, et découper ajouterait un shuffle. Forcé (`forceOptimizeSkewedJoin`), il découpe (tâche la plus longue de 0,94 s à 0,18 s), mais le shuffle ajouté annule le gain : 5,8 s contre 5,7 s.
- **Cache justifié par la mesure** : sur une base coûteuse (CSV + jointure) réutilisée trois fois, −43 % ; sur une base bon marché (Parquet), +84 % : relire est moins cher que mettre en cache. D'où le `persist` du silver, dont le résultat des règles sert deux fois.
- **Trois plans d'exécution commentés** : naïf, optimisé, skew avec et sans AQE forcé ([docs/lot7/explain/](lot7/explain/)).

### 5.4 Limites du volet streaming et performance

- Les 6 dernières minutes de mesures ne sont écrites dans les fenêtres qu'au passage du watermark : à l'arrêt du flux, elles manquent.
- La source est un dossier de fichiers, pas Kafka (hors périmètre de l'énoncé). La fenêtre d'une minute et le déclencheur de 10 s ne sont pas justifiés par une mesure.
- Le jeu de 4 M de lignes du lot 6 est J1 copié 40 fois, pas une vraie livraison ; une seule mesure sur ce jeu.
- Benchmark sur une seule machine et 2 cœurs d'exécution : les écarts d'entrées-sorties sont sous-estimés, ceux de CPU surestimés ; la version optimisée (1,9 s) approche les frais fixes d'un job, et 16 partitions est un réglage propre à ce cluster.

## 6. Responsable qualité et delivery : industrialisation, panne, documentation

Lots 0, 8 et 9.

### 6.1 Code modulaire et configuration externalisée

- **Modules par couche** (`src/bronze`, `src/silver`, `src/gold`, `src/streaming`) et un socle commun (`src/common`) : configuration, session Spark, journal, audit, normalisations, moteur de règles.
- **Configuration en couches** : `config/pipeline.yaml` (chemins, périodes des livraisons, seuils, watermark) complété par `config/local.yaml` ou `config/cluster.yaml`, choisi par `PIPELINE_ENV`. Aucun chemin n'est écrit en dur.
- **Même code en local et sur le cluster** : `src/exemple.py` donne les mêmes comptes en Spark local sur disque et sur YARN avec HDFS ([exemple local](lot8/exemple_local.txt), [exemple cluster](lot8/exemple_cluster.txt)).
- **Pas d'UDF Python** : toutes les transformations utilisent des fonctions natives Spark (`regexp_extract`, `sha2`, `xxhash64`, fenêtres), exécutées dans la JVM.

### 6.2 Journalisation et table d'audit

Chaque job passe par le même squelette (`lancer_job`) : un journal par exécution (`logs/<job>_<horodatage>.log`) et, pour chaque étape, une ligne dans la table d'audit `/audit/executions` : job, livraison, début, fin, durée, statut (`OK`, `ECART`, `ERREUR`, `ARRET`), lignes lues, écrites, rejetées et doublons, message, chemin du journal. L'`app_id` relie la ligne au job dans YARN et le History Server. Une étape non bloquante en erreur n'arrête pas les suivantes ; le job finit quand même en échec. `scripts/consulter_audit.py` affiche les dernières exécutions, les échecs et la durée habituelle de chaque étape ([exemple](lot8/audit_cluster.txt)).

### 6.3 Tests et CI

- **215 tests pytest**, en Spark local, organisés par couche : règles métier (motifs de rejet, SCD2, prix à la date de commande, pseudonymisation, watermark, reprise), cas limites (ligne vide, en-têtes différents, colonne nouvelle, événement en retard), pipeline complet sur une livraison de démonstration.
- **CI GitHub Actions sur chaque pull request**, en trois jobs : vérifications statiques (syntaxe, configuration, Docker Compose, scripts shell), tests par couche (une étape par fichier, rapport JUnit), puis exemple et pipeline en local.
- **Garde-fou** : une étape échoue si un fichier de test n'a pas d'étape dans la CI. Elle vient d'un constat du lot 8 : 51 tests silver ne tournaient jamais en CI, à cause d'un chemin erroné.
- **Le dictionnaire de données est testé** : les tests comparent chaque table produite au dictionnaire, colonne par colonne et type par type.

### 6.4 Panne d'un DataNode et incident réel

**Simulation** (`scripts/simuler_panne_datanode.sh`, [journal](lot8/panne/journal.txt)) : arrêt brutal de datanode3, lecture d'un fichier de 300 Mo et d'un jeu Parquet de 6 M de lignes à chaque phase, `fsck` avant, pendant et après.

| Phase | Fichier (md5) | Jeu Parquet (Spark sur YARN) | Durée de lecture |
|---|---|---|---:|
| Référence, 3 DataNodes | référence | 6 000 000 lignes, empreinte de référence | 1 s |
| Panne, NameNode pas encore averti | identique | identique | 1 à 2 s |
| Panne, copies du DataNode retirées | identique | identique | 2 s |
| Après relance | identique | identique | 1 s |

Le NameNode a déclaré datanode3 mort au bout de **632 s**, pour 630 s calculées (2 × 300 s de revérification + 10 × 3 s de battement de cœur). Grâce au réglage « stale » (DataNode muet depuis 30 s placé en dernier pour les lectures), les lectures n'attendent pas pendant ces dix minutes. Un fichier écrit pendant la panne n'a que 2 copies, puis 3 après le retour du DataNode.

**L'incident réel.** La première simulation a échoué : avec un DataNode arrêté, des données étaient illisibles alors que `fsck` affichait `HEALTHY`. L'enquête ([fiche d'incident](lot8/FICHE_INCIDENT_DATANODE.md)) a remonté à un test du lot 7 qui avait relancé deux DataNodes dans l'ordre inverse : Docker leur avait échangé leurs adresses IP, et le NameNode avait supprimé 1 557 copies réelles sur datanode2 tout en continuant à les compter. Correction : redémarrage du NameNode, qui reconstruit sa carte des blocs à partir des DataNodes, puis re-réplication des 1 557 blocs en 1 357 s ([rereplication.txt](lot8/incident/rereplication.txt)). Aucune donnée perdue. Prévention : adresses IP fixes, validées en rejouant deux fois la séquence fautive, et une consigne dans le runbook (comptes de blocs égaux après chaque relance de DataNode).

### 6.5 Documentation et rendu

- [README](../README.md) : présentation, structure, démarrage en cinq étapes.
- [Runbook](RUNBOOK.md) : lancer chaque job, vérifier une exécution, réagir à neuf types d'incidents. Les durées et le comportement qu'il annonce sont mesurés ([docs/lot9/](lot9/)).
- [Dictionnaire de données](DICTIONNAIRE_DONNEES.md) : 34 tables, 357 colonnes, chacune avec son type réel et sa règle ; vérifié en CI.
- Fiche d'incident complète (symptôme, hypothèses, preuves, cause, correction, validation, prévention).

### 6.6 Limites du volet qualité

- Les pull requests ont été relues en relançant la plateforme (organisation en relais), mais sans revue formelle visible sur GitHub.
- Le document de cadrage du lot 0 n'est pas dans le dépôt ; les issues #14, #18, #19, #21 et #24 sont restées ouvertes alors que leur code est fusionné.
- Les tests tournent en Spark local, pas sur YARN : la CI ne dispose pas d'un cluster.

## 7. Limites et suites

| Limite | Conséquence | Suite proposée |
|---|---|---|
| J2 et J3 jamais ingérés (seul l'échantillon J1 est dans le dépôt) | rejeu multi-livraisons, fermeture des versions SCD2 sur un delta, doublons entre livraisons et changement de schéma démontrés par les tests seulement | ingérer J2 et J3 dès leur mise à disposition et versionner les sorties de vérification |
| Volume de l'échantillon (101 200 commandes, contre environ 4 M par vraie livraison) | les durées des pipelines sont surtout des frais fixes | relancer le pipeline sur J1 × 40 (`agrandir_jeu_lot6.sh`) et mesurer |
| Une seule machine, un seul rack | tolérance démontrée pour un DataNode, pas pour une machine | déployer sur plusieurs machines |
| Authentification simple | droits contournables par `HADOOP_USER_NAME` | Kerberos |
| Sel visible dans le plan d'exécution | fuite possible par le History Server | coffre de secrets, ou empreinte calculée hors du plan |
| Erasure coding non appliqué | disque doublé sur `/raw` et `/bronze` | RS-6-3 sur un cluster d'au moins 9 DataNodes |
| Un job Spark à la fois | un flux continu bloque les batchs | plus de NodeManagers, ou une file YARN dédiée au streaming |

## 8. Synthèse des résultats

| Exigence | Résultat | Preuve |
|---|---|---|
| Cluster reproductible, relance en moins de 10 min | 9 conteneurs, relance en 60 s (image construite) | [relance_cluster.txt](lot9/relance_cluster.txt) |
| Panne de DataNode, fsck analysé | données lisibles à chaque phase ; incident réel corrigé et prévenu | [fiche d'incident](lot8/FICHE_INCIDENT_DATANODE.md) |
| Erasure coding comparé | ×1,50 contre ×3,00 ; 1 panne tolérée contre 2 | [§ 3.5](#35-réplication-3-contre-erasure-coding) |
| Bronze sans perte, rejeu sans doublon | 101 200 = 101 200 ; partition remplacée | [§ 3.3](#33-ingestion-bronze) |
| Propres + rejets + doublons = total | 98 181 + 1 841 + 1 178 = 101 200 | [§ 4.1](#41-contrôles-qualité-en-un-seul-passage) |
| SCD2, prix à la date de commande | 0 ligne au-dessus du prix applicable, contre 7 012 au prix courant | [§ 4.3](#43-historique-des-produits-scd-type-2-et-pseudonymisation) |
| Au moins 6 indicateurs, top N, moyenne mobile | 8 indicateurs | [§ 4.4](#44-gold--modèle-en-étoile-et-indicateurs) |
| Streaming : watermark, déduplication, reprise, idempotence | 10 783 = 10 496 + 86 + 201 ; 160 fichiers avant et après rejeu | [§ 5.1](#51-streaming-capteurs) |
| MapReduce contre Spark chiffré | 145,8 s contre 24,1 s sur 4 M de lignes | [§ 5.2](#52-mapreduce-contre-spark) |
| Benchmark, au moins trois leviers classés | ×17,9 ; six leviers classés ; trois plans commentés | [§ 5.3](#53-performance--version-naïve-contre-version-optimisée) |
| Tests, CI, audit | 215 tests, CI sur chaque PR, table d'audit | [§ 6.2](#62-journalisation-et-table-daudit), [§ 6.3](#63-tests-et-ci) |
| Documentation | README, runbook, dictionnaire vérifié, fiche d'incident | [§ 6.5](#65-documentation-et-rendu) |

## 9. Relecture

L'énoncé demande une partie par rôle relue par tout le groupe. Chaque membre coche les parties qu'il a relues et signale ses corrections dans la pull request.

| Partie | Mohamed-Chiha | Gauthier-Damien | TAKARROUHT-Hamza | Arch-Tux |
|---|:---:|:---:|:---:|:---:|
| 1-2. Organisation et architecture | ☐ | ☐ | ☐ | ☐ |
| 3. Architecte plateforme | ☐ | ☐ | ☐ | ☐ |
| 4. Data engineer batch | ☐ | ☐ | ☐ | ☐ |
| 5. Streaming et performance | ☐ | ☐ | ☐ | ☐ |
| 6. Qualité et delivery | ☐ | ☐ | ☐ | ☐ |
| 7-8. Limites et synthèse | ☐ | ☐ | ☐ | ☐ |
