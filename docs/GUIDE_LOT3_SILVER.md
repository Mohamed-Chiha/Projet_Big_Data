# Guide du lot 3 : couche silver

Ce guide explique tout ce qu'il faut faire pour le lot 3 : ce que le sujet demande, ce qu'il faut corriger avant de commencer, les anomalies trouvées dans l'échantillon J1, les règles à appliquer et le code à écrire, étape par étape.

> **Rappel sur les jalons.** Dans le sujet, le **jalon J2** demande la couche silver complète, **mais aussi** des tests, une première CI qui tourne et l'ingestion de la livraison J2. Ce guide couvre donc aussi les tests pytest et la CI (sections 7 et 8).

---

## 1. Ce que le sujet demande

**Lot 3 · Couche silver** (texte du sujet) : schémas explicites, contrôles qualité en un seul passage, table de rejets avec motif, déduplication, historisation des produits en SCD type 2, pseudonymisation des données personnelles. Vérifier que lignes propres + rejets + doublons = total.

Ce que la grille d'évaluation regarde (critère « Pipelines Spark », 4 points) :

| Niveau | Ce qu'il faut montrer |
|---|---|
| Satisfaisant | Bronze, silver et gold distincts. Table de rejets avec motif. Égalité **propres + rejets + doublons = total** vérifiée. Rejeu sans doublon. |
| Excellent | En plus : **SCD type 2 correct** (prix à la date de commande), **gestion d'un changement de schéma**, **pseudonymisation justifiée**. |

Contraintes qui s'appliquent aussi ici :
- les traitements finaux tournent **sur YARN** (les tests pytest, eux, peuvent tourner en local) ;
- **pas d'UDF Python** quand une fonction native existe : tout ce guide utilise uniquement `pyspark.sql.functions` ;
- chaque choix est **justifié par une mesure ou un calcul** (d'où les chiffres de la section 3) ;
- fuseau horaire de référence **Europe/Paris**.

---

## 2. Vérification de l'environnement

### 2.1 Ce qui est en place

| Élément | État |
|---|---|
| Cluster (lot 1) | Hadoop 3.3.6, Spark 3.5.1, Java 11. 3 DataNodes, 2 NodeManagers, History Server. `spark.master yarn` dans `spark-defaults.conf`. |
| Arborescence HDFS | `/raw /bronze /silver /rejects /gold /checkpoints`, propriétaire `etl`, quotas posés. |
| Bronze J1 | `src/bronze/ingestion.py`, Parquet partitionné par `ingest_date`, rejeu idempotent (`partitionOverwriteMode=dynamic`). 101 200 commandes, 592 produits, 5 127 clients, 50 000 lignes de logs. |
| Image Docker | Python 3, `pyyaml` et `pytest` déjà installés. |
| Dossiers `src/silver`, `src/common` | Créés mais vides. |

> Chaque membre fait tourner son propre cluster dans Ubuntu sous WSL. Lancez les vérifications du 2.3 sur votre machine avant de commencer.

### 2.2 Problèmes à corriger avant de coder

| # | Problème | Gravité | Correction |
|---|---|---|---|
| 1 | **La CI ne se déclenche jamais** : `ci.yml` écoutait la branche `main`, alors que la branche du dépôt s'appelle `master`. En plus, elle ne lançait aucun test. | **Bloquant pour le jalon J2** | ✅ Corrigé : voir section 8. |
| 2 | **Le bronze perd des informations sans le dire.** Avec le mode CSV par défaut (PERMISSIVE, sans `_corrupt_record`), Spark coupe les lignes qui ont trop de champs et complète avec `null` celles qui en ont trop peu. Dans l'échantillon : 13 lignes à 12 champs (le surplus disparaît), 26 lignes tronquées, 17 lignes séparées par des `;` (toute la ligne se retrouve dans `order_id`). Les 13 premières sont **indétectables** en silver. | Élevée | ✅ Corrigé dans `src/bronze/ingestion.py` (2.4). Reste à rejouer J1 : le rejeu est sans risque. |
| 3 | `ETAT_PROJET.md` était obsolète (il décrivait un cluster partagé) et les fichiers avaient des fins de ligne Windows. | Faible | ✅ Fichier supprimé, lien retiré du README. Sous Windows : `git config core.autocrlf input`. |
| 4 | Pas de dossier `tests/`, pas de fichier de configuration, pas de `requirements.txt`. | Moyenne | ✅ `tests/`, `pytest.ini` et `requirements.txt` créés. Reste `conf/pipeline.yaml` (section 5). |
| 5 | Dans le conteneur `client`, `pytest` ne trouve pas `pyspark` : pyspark est livré avec Spark, mais il n'est pas dans le `PYTHONPATH`. | Moyenne | ✅ `scripts/lancer_tests.sh` règle le `PYTHONPATH`. |
| 6 | Spark 3 lève une `SparkUpgradeException` (au lieu de renvoyer `null`) sur certaines dates ambiguës. Les commandes contiennent 5 formats de date différents. | Moyenne | `spark.sql.legacy.timeParserPolicy=CORRECTED` (fait dans `common/spark.py`). |
| 7 | En local, l'échantillon est dans `data/echantillon/J1`, alors que le README attend `data/raw/J1`. | Faible | Ça ne gêne que le développement en local. Les tests utilisent leurs propres petites données (section 7). |
| 8 | Remarque : `ingest_date` vaut `J1` et non une date, alors que le sujet parle de « date d'ingestion ». | Faible | On peut le laisser (c'est cohérent et le rejeu fonctionne). Il faut le **justifier** dans le rapport, ou ajouter une colonne `ingest_ts` (elle existe déjà). |

### 2.3 Vérifications sur le cluster (5 minutes)

Dans un terminal Ubuntu (WSL), depuis le dossier du dépôt :

```bash
git pull
cd docker && docker compose start && cd ..
docker ps --format '{{.Names}}\t{{.Status}}'                     # 9 conteneurs « Up »
docker exec client hdfs dfsadmin -report | grep "Live datanodes"   # attendu : 3
docker exec client yarn node -list                                 # attendu : 2 nœuds RUNNING
docker exec client hdfs dfs -ls /bronze/commandes                  # ingest_date=J1
docker exec client hdfs dfs -count -q -h -v /silver /rejects       # quotas présents
docker exec client bash /workspace/scripts/lancer_tests.sh          # tests verts
```

### 2.4 Correction du bronze (problème n°2) : faite

`src/bronze/ingestion.py` applique maintenant les consignes :

| Consigne | Ce que fait le code |
|---|---|
| Schéma explicite | Schéma tout en texte construit depuis l'en-tête (`schema_texte`), plus `_corrupt_record` |
| Aucune perte | Mode `PERMISSIVE` + `columnNameOfCorruptRecord` : la ligne mal formée est copiée **en entier** dans `_corrupt_record` (les champs en trop ne disparaissent plus) |
| Égalité vérifiée | `controler_brut` compte les lignes des fichiers bruts (moins un en-tête par fichier et les lignes vides) et les compare au bronze écrit. L'écart arrête le job. |
| Changement de schéma | Une colonne nouvelle arrive en bronze sans changer le code ; `comparer_schema` l'affiche (`[SCHEMA] nouvelles colonnes`). Des en-têtes différents entre parts d'une même livraison arrêtent le job. |
| Rejeu sans doublon | Inchangé (`partitionOverwriteMode=dynamic`) |

Après le rejeu de J1, résultat attendu :

```
[OK] commandes : 101200 lignes attendues, 101200 en bronze (dont 56 mal formées, 0 lignes vides ignorées)
[OK] produits : 592 lignes attendues, 592 en bronze (dont 0 mal formées, 0 lignes vides ignorées)
[OK] clients : 5127 lignes attendues, 5127 en bronze (dont 0 mal formées, 0 lignes vides ignorées)
[OK] logs_web : 50000 lignes attendues, 50000 en bronze
```

Les tests correspondants sont dans `tests/test_bronze.py`.

---

## 3. Anomalies trouvées dans l'échantillon J1 (mesurées)

Le sujet impose de **découvrir et mesurer** les anomalies. Les chiffres ci-dessous viennent d'un profilage de l'échantillon (`data/echantillon/J1`). Ils servent de **valeurs de référence** pour vérifier vos jobs Spark.

### 3.1 Commandes (101 200 lignes hors en-têtes)

| Anomalie | Lignes | Exemples |
|---|---|---|
| Ligne au mauvais nombre de champs | 56 | séparateur `;`, ligne coupée, `...,COMPLETED,EXTRA,42` |
| `order_ts` dans un autre format (récupérable) | 217 | `2026-01-21 11:32:38` (76), `21/01/2026 16:16:21` (59), epoch en ms `1769079104000` (82) |
| `order_ts` illisible | 47 (+16 vides) | `N/A`, `hier`, vide |
| `order_ts` hors du mois livré | 508 | décembre 2025 (490), janvier **2030** (18) |
| `customer_id` vide | 330 | |
| `product_id` au mauvais format | 216 | `P995038` (7 chiffres) |
| `quantity` invalide | 413 | `abc`, `2 pcs`, `NaN`, vide, `0`, négatives |
| `unit_price_eur` invalide | 255 | vide (195), négatif (60) |
| `country` non normalisé | ~400 | ` FR `, `fr`, `France`, `FRA`, `Deutschland`, `USA`… |
| `country` vide | 108 | **Récupérable** grâce à l'entrepôt : `WH-FR-01` → `FR` |
| `status` en minuscules | 113 | `completed` |
| Doublons exacts | 1 000 | même ligne deux fois |
| Même `order_id` avec un statut différent | 199 | `CANCELLED`/`COMPLETED` (105), `COMPLETED`/`RETURNED` (74)… |
| Quantité atypique (> 200) | 261 | valeur possible : **signalée, pas rejetée** |
| Produit valide mais absent du référentiel | 52 lignes | `P00501`–`P00507` |
| Client absent du référentiel | 198 lignes | `C9561156` |
| **Déséquilibre de clé** | — | `P00042` = 25 286 lignes (25 %), médiane 79 → **ratio max/médiane = 320** (à garder pour le lot 7) |

**Résultat attendu avec les règles de la section 5** :

| | Lignes |
|---|---|
| Total bronze | **101 200** |
| Rejets | **1 841** (56 malformées + 1 785 par règle ; aucune ligne n'a plusieurs motifs) |
| Doublons | **1 178** (après rejet ; certains doublons étaient déjà rejetés) |
| Propres | **98 181** |
| Vérification | 98 181 + 1 841 + 1 178 = **101 200** ✔ |

### 3.2 Produits (592 lignes, 500 produits)

| Anomalie | Lignes |
|---|---|
| Doublons exacts | 8 |
| Même `product_id` et même `updated_at`, contenu différent (`P00168` : famille en minuscules, prix 66,62 contre 82,62, `extracted_at` différent) | 1 |
| Prix avec virgule (`205,16`) | 2 → récupérables |
| Prix négatif | 2 → rejet |
| `family` mal écrite (`DOMOTIQUE`, ` Câblage `, `distribution électrique`) | 19 |
| Versions par produit | 1 version : 413 produits ; 2 : 82 ; 3 : 5 |

Attendu : **581 versions propres + 2 rejets + 9 doublons = 592**, pour 500 produits.

Exemple SCD2 à montrer en soutenance : `P00042` vaut 49,22 € à partir du 01/10/2025, puis 43,62 € à partir du 09/01/2026.

### 3.3 Clients (5 127 lignes, 5 000 clients)

| Anomalie | Lignes |
|---|---|
| Doublons exacts | 83 |
| Doublons à la casse ou aux espaces près (email en majuscules, `company_name` avec espaces) | 44 |
| Email vide | 142 |
| Email invalide (`eva.jones59_at_automationlisas.fr`) | quelques-unes |
| Téléphone vide | 57 |
| Pays vide / non normalisé | 111 / 45 |
| Segment vide | 53 |
| `created_at` au format `dd/MM/yyyy` | 25 |

Attendu : **5 000 propres + 0 rejet + 127 doublons = 5 127**.

### 3.4 Logs web (50 000 lignes)

191 lignes ne respectent pas le format Apache combined (lignes vides, lignes coupées). Statuts : 200 (46 025), **404 (1 732)**, 304, **500 (499)**, 302, 301, 403, 401, 503. Attendu : **49 809 propres + 191 rejets**.

---

## 4. Organisation du code

```
conf/
  pipeline.yaml              # chemins, périodes des livraisons, réglages Spark
src/
  common/
    config.py                # lecture de pipeline.yaml
    spark.py                 # création de la SparkSession (fuseau, parser de dates…)
    normalisation.py         # pays, dates, textes : fonctions natives réutilisables
    qualite.py               # moteur de règles « en un seul passage »
    audit.py                 # table d'audit des exécutions
    hdfs.py                  # renommer / supprimer un dossier HDFS
  silver/
    produits.py              # SCD type 2
    clients.py               # déduplication + pseudonymisation
    commandes.py             # qualité, rejets, déduplication
    logs_web.py              # parsing Apache
    run_silver.py            # lance les 4 jobs dans le bon ordre
tests/
  conftest.py                # SparkSession locale pour pytest
  test_normalisation.py
  test_commandes.py
  test_produits_scd2.py
  test_clients.py
  test_logs_web.py
scripts/
  lancer_silver.sh           # zip du code + spark-submit sur YARN
requirements.txt             # pyspark==3.5.1, pytest, pyyaml
```

**Règle de conception qui rend les tests possibles :** chaque job sépare des **fonctions pures** `DataFrame → DataFrame` (normaliser, appliquer les règles, dédupliquer, construire la SCD2), qu'on teste en local, et une fonction `main()` qui lit et écrit sur HDFS.

**Ordre d'exécution :** `produits` → `clients` → `commandes` (qui a besoin des deux référentiels pour signaler les orphelins) → `logs_web`.

### 4.1 Branches Git (pour que chacun ait un historique lisible)

| Branche | Contenu | Proposition |
|---|---|---|
| `feat/lot3-socle` | `common/`, `conf/`, correction du bronze, `requirements.txt` | Data engineer batch |
| `feat/lot3-commandes` | `silver/commandes.py` + tests | Data engineer batch |
| `feat/lot3-produits-scd2` | `silver/produits.py` + tests | Streaming / performance |
| `feat/lot3-clients-logs` | `silver/clients.py`, `silver/logs_web.py` + tests | Architecte plateforme |
| `feat/ci-tests` | `ci.yml`, `conftest.py` | Qualité et delivery |

Une Pull Request par branche, **relue par un autre membre** (la grille « Excellent » demande des revues de code visibles).

---

## 5. Étapes détaillées

### Étape 1 · Le socle commun

**`conf/pipeline.yaml`**

```yaml
hdfs: hdfs://namenode:8020
chemins:
  bronze: /bronze
  silver: /silver
  rejets: /rejects
  audit: /silver/_audit
livraisons:            # période de commandes attendue dans chaque livraison
  J1: {debut: "2026-01-01", fin: "2026-02-01"}
  J2: {debut: "2026-02-01", fin: "2026-03-01"}
  J3: {debut: "2026-03-01", fin: "2026-04-01"}
spark:
  shuffle_partitions: 16   # 200 par défaut : beaucoup trop pour 100 000 lignes (à mesurer au lot 7)
```

**`src/common/config.py`**

```python
import os
import yaml

def charger_config(chemin=None):
    chemin = chemin or os.environ.get("PIPELINE_CONF", "/workspace/conf/pipeline.yaml")
    with open(chemin, encoding="utf-8") as f:
        return yaml.safe_load(f)
```

**`src/common/spark.py`**

```python
from pyspark.sql import SparkSession

def creer_session(nom, conf):
    return (SparkSession.builder.appName(nom)
            .config("spark.sql.session.timeZone", "Europe/Paris")      # règle métier
            .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")  # null au lieu d'une exception
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.sql.shuffle.partitions", conf["spark"]["shuffle_partitions"])
            .getOrCreate())
```

**`src/common/normalisation.py`** : uniquement des fonctions natives, donc pas d'UDF.

```python
from pyspark.sql import functions as F

PAYS = {
    "FR": "FR", "FRA": "FR", "FRANCE": "FR",
    "DE": "DE", "DEU": "DE", "DEUTSCHLAND": "DE", "GERMANY": "DE",
    "ES": "ES", "ESP": "ES", "ESPAÑA": "ES", "SPAIN": "ES",
    "IT": "IT", "ITA": "IT", "ITALIA": "IT", "ITALY": "IT",
    "GB": "GB", "GBR": "GB", "UNITED KINGDOM": "GB", "UK": "GB",
    "US": "US", "USA": "US", "UNITED STATES": "US",
    "PL": "PL", "POL": "PL", "POLSKA": "PL", "POLAND": "PL",
    "CN": "CN", "CHN": "CN", "CHINA": "CN",
    "BE": "BE", "BEL": "BE", "BELGIQUE": "BE", "BELGIUM": "BE",
    "NL": "NL", "NLD": "NL", "NEDERLAND": "NL", "NETHERLANDS": "NL",
}
_CARTE_PAYS = F.create_map(*[F.lit(x) for kv in PAYS.items() for x in kv])

def texte(col):
    """Supprime les espaces autour ; une chaîne vide devient null."""
    c = F.trim(F.col(col))
    return F.when(c == "", None).otherwise(c)

def pays(col):
    """« fr », « France », « FRA » → « FR ». Inconnu → null."""
    return _CARTE_PAYS[F.upper(F.trim(F.col(col)))]

def horodatage(col):
    """Accepte les 4 formats rencontrés ; sinon null. Heure de Paris."""
    c = F.trim(F.col(col))
    return F.coalesce(
        F.to_timestamp(c, "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(c, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(c, "dd/MM/yyyy HH:mm:ss"),
        F.when(c.rlike(r"^\d{13}$"), F.timestamp_millis(c.cast("long"))),
    )

def date(col):
    c = F.trim(F.col(col))
    return F.coalesce(F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "dd/MM/yyyy"))

def montant(col):
    """« 205,16 » → 205.16. Type décimal, pas double : pas d'erreur d'arrondi sur des euros."""
    return F.regexp_replace(F.trim(F.col(col)), ",", ".").cast("decimal(12,2)")
```

**`src/common/qualite.py`** : le cœur de « contrôles qualité en un seul passage ».

```python
from pyspark.sql import functions as F

def appliquer_regles(df, regles):
    """regles = liste de (motif, condition_de_rejet).
    Toutes les règles sont évaluées dans UNE seule projection : Spark lit les
    données une fois et calcule un tableau des motifs pour chaque ligne."""
    motifs = F.array_compact(F.array(*[F.when(cond, F.lit(nom)) for nom, cond in regles]))
    return df.withColumn("motifs_rejet", motifs)
```

Pourquoi c'est « un seul passage » : on n'enchaîne pas 8 `filter()` suivis de 8 `count()` (8 lectures). On calcule une colonne `motifs_rejet` puis on sépare. Le `explain()` le montre : un seul `FileScan parquet` suivi d'un `Project`. **Gardez ce plan commenté pour le rapport** : c'est le premier des trois `explain` demandés par la grille.

**`src/common/audit.py`**

```python
from pyspark.sql import functions as F, Row

def ecrire_audit(spark, chemin, job, jour, debut, statut, comptes):
    ligne = Row(app_id=spark.sparkContext.applicationId, job=job, jour=jour,
                debut=debut, statut=statut,
                n_total=comptes.get("total"), n_propres=comptes.get("propres"),
                n_rejets=comptes.get("rejets"), n_doublons=comptes.get("doublons"))
    (spark.createDataFrame([ligne]).withColumn("fin", F.current_timestamp())
          .write.mode("append").parquet(chemin))
```

(La table d'audit fait partie du lot 8, mais la poser maintenant ne coûte rien et prouve l'égalité à chaque exécution.)

---

### Étape 2 · Produits et SCD type 2 (`src/silver/produits.py`)

**Principe.** Une ligne de `produits` est une **version** d'un produit, valable à partir de `updated_at`. La SCD2 ajoute à chaque version une date de fin (`valid_to`, la date de la version suivante), un indicateur `is_current` et une clé technique.

**Choix pour l'incrémental (J2 et J3 ne livrent que des deltas) :** la table silver est **recalculée à partir de toutes les partitions bronze** (J1 + J2 + J3), puisque le bronze les garde toutes. Ce choix est justifié par le volume : environ 600 lignes. Il apporte trois avantages :
- un nouveau delta ferme automatiquement l'ancienne version courante (le `lead()` est recalculé) ;
- le rejeu est idempotent par construction ;
- on évite le piège « lire et écraser le même dossier » (Spark refuse avec *Cannot overwrite a path that is also being read from*).

```python
from pyspark.sql import functions as F, Window
from src.common import normalisation as N

FAMILLES = {"domotique": "Domotique", "distribution électrique": "Distribution électrique",
            "éclairage": "Éclairage", "automatisme": "Automatisme",
            "câblage": "Câblage", "sécurité": "Sécurité"}
_CARTE_FAM = F.create_map(*[F.lit(x) for kv in FAMILLES.items() for x in kv])

def normaliser(df):
    return df.select(
        F.struct(*[F.col(c) for c in df.columns]).alias("brut"),   # pour les rejets
        N.texte("product_id").alias("product_id"),
        N.texte("product_name").alias("product_name"),
        F.coalesce(_CARTE_FAM[F.lower(F.trim("family"))], N.texte("family")).alias("family"),
        N.texte("category").alias("category"),
        N.montant("unit_price_eur").alias("unit_price_eur"),
        N.date("updated_at").alias("valid_from"),
        F.to_timestamp(F.trim("extracted_at"), "yyyy-MM-dd'T'HH:mm:ss").alias("extracted_at"),
        F.col("ingest_date"),
    )

REGLES = [
    ("product_id_invalide", ~F.col("product_id").rlike(r"^P\d{5}$") | F.col("product_id").isNull()),
    ("prix_invalide", F.col("unit_price_eur").isNull() | (F.col("unit_price_eur") <= 0)),
    ("date_version_invalide", F.col("valid_from").isNull()),
]

def dedupliquer(valides):
    """Même produit, même date de version : on garde l'extraction la plus récente."""
    w = Window.partitionBy("product_id", "valid_from").orderBy(
        F.col("extracted_at").desc(), F.col("ingest_date").desc())
    r = valides.withColumn("_rn", F.row_number().over(w))
    return r.filter("_rn = 1").drop("_rn"), r.filter("_rn > 1").drop("_rn")

def construire_scd2(versions):
    w = Window.partitionBy("product_id").orderBy("valid_from")
    return (versions
            .withColumn("valid_to", F.lead("valid_from").over(w))      # exclusive
            .withColumn("is_current", F.col("valid_to").isNull())
            .withColumn("version", F.row_number().over(w))
            .withColumn("product_sk", F.xxhash64("product_id", "valid_from"))
            .drop("brut", "motifs_rejet"))
```

**Règle d'utilisation (pour le gold)** : le prix applicable à une commande est celui de la version telle que
`valid_from <= to_date(order_ts) < coalesce(valid_to, '9999-12-31')`.

**Point à décider et à documenter :** une commande antérieure à la première version de son produit n'a pas de prix catalogue. Dans J1, ce cas ne concerne que des commandes de décembre 2025, déjà rejetées. Il pourra réapparaître avec J2 ou J3.

Écriture : `mode("overwrite")` sur `/silver/produits`, sans partitionnement (table minuscule : un seul fichier, justifié par la taille).

Test de démonstration : `P00042` → 2 versions, la première avec `valid_to = 2026-01-09`, la seconde `is_current = true`.

---

### Étape 3 · Clients et pseudonymisation (`src/silver/clients.py`)

Comme pour les produits, la table est recalculée depuis toutes les partitions bronze. Pour un même client, on garde la **dernière** version (`updated_at` le plus récent, puis la livraison la plus récente). C'est une SCD de type 1, ce qui suffit : le sujet n'exige l'historique que pour les produits.

**Normalisation avant déduplication (important)** : il faut `trim` sur tous les textes et passer l'email en minuscules **avant** de dédupliquer. Sinon, les 44 doublons « à la casse près » ne sont pas détectés.

**Pseudonymisation : ce qu'il faut faire et pourquoi.**

| Colonne | Donnée personnelle ? | Traitement |
|---|---|---|
| `contact_first_name`, `contact_last_name`, `phone` | Oui, directe | **Supprimées** (aucun indicateur n'en a besoin : minimisation, RGPD art. 5) |
| `email` | Oui, directe | Remplacé par `email_hash` = SHA-256(sel secret + email) et `email_domaine` (garde une valeur d'analyse) |
| `customer_id` | Identifiant indirect | Conservé : c'est la clé de jointure, déjà pseudonyme |
| `company_name`, `city`, `country`, `segment` | Personne morale ou donnée peu identifiante | Conservés |

Pourquoi un **hachage salé** plutôt qu'un hachage simple : sans sel, il suffit de hacher une liste d'emails connus pour retrouver qui est qui (attaque par dictionnaire). Avec un sel secret, on ne peut pas faire le lien sans la clé, mais le pseudonyme reste **stable** d'une livraison à l'autre, donc on peut toujours dédupliquer et joindre. C'est une **pseudonymisation** au sens du RGPD (art. 4.5) et non une anonymisation : les données restent personnelles, et le sel doit être protégé.

```python
import os
from pyspark.sql import functions as F, Window
from src.common import normalisation as N

EMAIL_OK = r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$"

def normaliser(df):
    email = F.lower(N.texte("email"))
    return df.select(
        F.struct(*[F.col(c) for c in df.columns]).alias("brut"),
        N.texte("customer_id").alias("customer_id"),
        N.texte("company_name").alias("company_name"),
        email.alias("email"),
        N.pays("country").alias("country"),
        N.texte("city").alias("city"),
        F.coalesce(N.texte("segment"), F.lit("Non renseigné")).alias("segment"),
        N.date("created_at").alias("created_at"),
        F.to_timestamp(F.trim("updated_at"), "yyyy-MM-dd'T'HH:mm:ss").alias("updated_at"),
        F.col("ingest_date"),
    )

REGLES = [
    ("customer_id_invalide", F.col("customer_id").isNull() | ~F.col("customer_id").rlike(r"^C\d{7}$")),
]

def pseudonymiser(df, sel):
    email_valide = F.col("email").rlike(EMAIL_OK)
    return (df
        .withColumn("email_valide", F.coalesce(email_valide, F.lit(False)))
        .withColumn("email_hash", F.when(email_valide, F.sha2(F.concat(F.lit(sel), F.col("email")), 256)))
        .withColumn("email_domaine", F.when(email_valide, F.substring_index("email", "@", -1)))
        .drop("email"))

def dedupliquer(valides):
    w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc(), F.col("ingest_date").desc())
    r = valides.withColumn("_rn", F.row_number().over(w))
    return r.filter("_rn = 1").drop("_rn"), r.filter("_rn > 1").drop("_rn")

# dans main() :
#   sel = os.environ["PSEUDO_SALT"]   # jamais dans Git : variable d'environnement (.env ignoré)
```

Un email invalide **ne rejette pas** le client (il reste utile pour les commandes) : il donne `email_valide = false`.

**Attention aux rejets :** la table `/rejects/clients` contient la colonne `brut`, donc des données personnelles **en clair**. Deux solutions : restreindre les droits (`hdfs dfs -chmod 700 /rejects/clients`), ou pseudonymiser aussi les rejets. Choisissez et écrivez-le dans le rapport.

**Limite à mentionner** : le sel passé par `F.lit()` est visible dans le plan d'exécution (onglet SQL du History Server). Pour le prototype c'est acceptable ; en production, on utiliserait un coffre de secrets et on limiterait l'accès à l'historique.

Lancement : `docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT=... client ...` (en mode client YARN, le driver tourne dans le conteneur `client`, et c'est lui qui lit la variable).

---

### Étape 4 · Commandes (`src/silver/commandes.py`)

#### 4.1 Table des règles qualité (à recopier dans le rapport)

| Motif | Condition | Décision | Lignes J1 |
|---|---|---|---|
| `ligne_malformee` | `_corrupt_record` non nul | rejet | 56 |
| `order_ts_invalide` | aucun des 4 formats ne marche | rejet | 63 |
| `order_ts_hors_periode` | hors `[debut, fin[` de la livraison | rejet (choix à justifier : 490 en déc. 2025, 18 en 2030) | 508 |
| `client_manquant` | `customer_id` vide | rejet (impossible de rattacher la commande) | 330 |
| `product_id_invalide` | ne respecte pas `^P\d{5}$` | rejet | 216 |
| `quantite_invalide` | pas un entier, ou ≤ 0 | rejet | 413 |
| `prix_invalide` | vide ou ≤ 0 | rejet | 255 |
| `pays_inconnu` | pas reconnu **et** pas récupérable par l'entrepôt | rejet | 0 (108 récupérés) |
| `statut_inconnu` / `canal_inconnu` | hors liste après passage en majuscules | rejet | 0 |
| *corrigé* | pays (`France` → `FR`), statut (`completed` → `COMPLETED`), formats de date | correction | ~700 |
| *signalé* | `quantity > 200` → `flag_quantite_atypique` | gardé | 259 |
| *signalé* | produit ou client absent du référentiel → `fk_produit_ok`, `fk_client_ok` | gardé | 52 / 198 |

Pourquoi les orphelins ne sont pas rejetés : un client ou un produit peut arriver dans un delta **ultérieur** (« late arriving dimension »). Les rejeter ferait perdre du chiffre d'affaires. Le gold les rattachera à un membre « inconnu ». C'est un choix défendable, mais il faut l'**écrire**.

#### 4.2 Code

```python
from pyspark.sql import functions as F, Window
from pyspark import StorageLevel
from src.common import normalisation as N
from src.common.qualite import appliquer_regles

STATUTS = ["COMPLETED", "SHIPPED", "CANCELLED", "RETURNED"]
CANAUX = ["web", "edi", "commercial", "partenaire"]
COLONNES_CONNUES = ["order_id", "order_ts", "customer_id", "product_id", "quantity",
                    "unit_price_eur", "country", "warehouse_id", "channel", "status"]

def normaliser(df):
    # Évolution de schéma : une colonne inconnue est conservée dans « brut » et signalée dans le journal
    nouvelles = set(df.columns) - set(COLONNES_CONNUES) - {"_corrupt_record", "ingest_date", "source_file", "ingest_ts"}
    if nouvelles:
        print(f"[SCHEMA] nouvelles colonnes détectées : {sorted(nouvelles)}")
    q = F.trim("quantity")
    pays_entrepot = F.when(F.col("warehouse_id").rlike(r"^WH-[A-Z]{2}-\d{2}$"),
                           F.substring("warehouse_id", 4, 2))
    return df.select(
        F.struct(*[F.col(c) for c in df.columns]).alias("brut"),
        F.col("_corrupt_record"),
        N.texte("order_id").alias("order_id"),
        N.horodatage("order_ts").alias("order_ts"),
        N.texte("customer_id").alias("customer_id"),
        N.texte("product_id").alias("product_id"),
        F.when(q.rlike(r"^\d+$"), q.cast("int")).alias("quantity"),
        N.montant("unit_price_eur").alias("unit_price_eur"),
        F.coalesce(N.pays("country"), pays_entrepot).alias("country"),
        N.texte("warehouse_id").alias("warehouse_id"),
        F.lower(N.texte("channel")).alias("channel"),
        F.upper(N.texte("status")).alias("status"),
        F.col("ingest_date"), F.col("source_file"),
    )

def regles(debut, fin):
    return [
        ("ligne_malformee", F.col("_corrupt_record").isNotNull()),
        ("order_ts_invalide", F.col("order_ts").isNull()),
        ("order_ts_hors_periode", (F.col("order_ts") < F.lit(debut).cast("timestamp"))
                                  | (F.col("order_ts") >= F.lit(fin).cast("timestamp"))),
        ("client_manquant", F.col("customer_id").isNull()),
        ("product_id_invalide", F.col("product_id").isNull() | ~F.col("product_id").rlike(r"^P\d{5}$")),
        ("quantite_invalide", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
        ("prix_invalide", F.col("unit_price_eur").isNull() | (F.col("unit_price_eur") <= 0)),
        ("pays_inconnu", F.col("country").isNull()),
        ("statut_inconnu", ~F.col("status").isin(STATUTS) | F.col("status").isNull()),
        ("canal_inconnu", ~F.col("channel").isin(CANAUX) | F.col("channel").isNull()),
    ]

# Même commande avec deux statuts : on garde le plus avancé dans le cycle de vie.
# HYPOTHÈSE à écrire dans le rapport (la source ne donne pas d'horodatage de mise à jour).
RANG = F.create_map(F.lit("RETURNED"), F.lit(4), F.lit("CANCELLED"), F.lit(3),
                    F.lit("COMPLETED"), F.lit(2), F.lit("SHIPPED"), F.lit(1))

def dedupliquer(valides):
    w = Window.partitionBy("order_id").orderBy(RANG[F.col("status")].desc(), F.col("source_file"))
    r = valides.withColumn("_rn", F.row_number().over(w))
    return r.filter("_rn = 1").drop("_rn"), r.filter("_rn > 1").drop("_rn")

def enrichir(propres, produits, clients):
    """Signale les orphelins. Les référentiels sont petits : broadcast,
    ce qui évite aussi le shuffle sur la clé déséquilibrée P00042."""
    ids_p = produits.select("product_id").distinct().withColumn("fk_produit_ok", F.lit(True))
    ids_c = clients.select("customer_id").withColumn("fk_client_ok", F.lit(True))
    return (propres
            .join(F.broadcast(ids_p), "product_id", "left")
            .join(F.broadcast(ids_c), "customer_id", "left")
            .fillna(False, ["fk_produit_ok", "fk_client_ok"])
            .withColumn("flag_quantite_atypique", F.col("quantity") > 200)
            .withColumn("order_date", F.to_date("order_ts"))
            .withColumn("montant_ligne", F.col("quantity") * F.col("unit_price_eur")))
```

#### 4.3 Le `main()` et la vérification de l'égalité

```python
def main(jour):
    conf = charger_config(); spark = creer_session(f"silver_commandes_{jour}", conf)
    base = conf["hdfs"]; p = conf["livraisons"][jour]

    bronze = spark.read.parquet(f"{base}/bronze/commandes").filter(F.col("ingest_date") == jour)
    n_total = bronze.count()

    tag = appliquer_regles(normaliser(bronze), regles(p["debut"], p["fin"])) \
            .persist(StorageLevel.MEMORY_AND_DISK)      # réutilisé 2 fois : rejets et valides
    rejets = tag.filter(F.size("motifs_rejet") > 0)
    valides = tag.filter(F.size("motifs_rejet") == 0)
    propres, doublons = dedupliquer(valides)

    produits = spark.read.parquet(f"{base}/silver/produits")
    clients = spark.read.parquet(f"{base}/silver/clients")
    propres = enrichir(propres, produits, clients)

    (propres.drop("brut", "_corrupt_record", "motifs_rejet", "source_file")
        .write.mode("overwrite").partitionBy("ingest_date").parquet(f"{base}/silver/commandes"))
    (rejets.select("brut.*", F.concat_ws("|", "motifs_rejet").alias("motif_rejet"),
                   F.current_timestamp().alias("rejete_le"))
        .write.mode("overwrite").partitionBy("ingest_date").parquet(f"{base}/rejects/commandes"))
    (doublons.select("brut.*", F.lit("doublon").alias("motif_rejet"))
        .write.mode("overwrite").partitionBy("ingest_date").parquet(f"{base}/rejects/commandes_doublons"))

    # Vérification sur ce qui est réellement écrit (relecture rapide de partitions Parquet)
    lire = lambda t: spark.read.parquet(f"{base}/{t}").filter(F.col("ingest_date") == jour).count()
    n_p, n_r, n_d = lire("silver/commandes"), lire("rejects/commandes"), lire("rejects/commandes_doublons")
    tag.unpersist()
    ok = n_total == n_p + n_r + n_d
    print(f"[{'OK' if ok else 'ÉCART'}] total={n_total} propres={n_p} rejets={n_r} doublons={n_d}")
    # ecrire_audit(...) puis :
    if not ok:
        raise SystemExit(1)
```

Pourquoi **partitionner par `ingest_date`** : c'est ce qui rend le rejeu idempotent (une relance remplace seulement sa partition), comme dans le bronze. La colonne `order_date` est ajoutée pour les filtres du gold. Le choix d'un autre partitionnement sera mesuré au lot 7.

Pourquoi le **`persist`** : `tag` sert deux fois (rejets et valides). Sans cache, Spark relit et recalcule le bronze à chaque écriture. À justifier par une mesure : comparez la durée des jobs dans le History Server avec et sans cache.

#### 4.4 Commandes en double entre deux livraisons (à préparer pour J2)

Si J2 contient des `order_id` déjà présents en J1 (une mise à jour de statut, par exemple), il faudra décider : soit les rejeter comme doublons (`left_anti` join avec les autres partitions de `/silver/commandes`), soit les considérer comme des mises à jour. **Mesurez-le dès l'arrivée de J2** (`join` sur `order_id` entre `ingest_date=J1` et `J2`), puis tranchez.

---

### Étape 5 · Logs web (`src/silver/logs_web.py`)

```python
from pyspark.sql import functions as F

REGEX = (r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) (\S+)" (\d{3}) (\d+|-) '
         r'"([^"]*)" "([^"]*)" (\d+)$')
CHAMPS = ["ip", "ts_brut", "methode", "url", "protocole", "statut", "octets",
          "referer", "user_agent", "temps_reponse_ms"]

def parser(df, sel):
    ok = F.col("value").rlike(REGEX)
    cols = [F.regexp_extract("value", REGEX, i + 1).alias(n) for i, n in enumerate(CHAMPS)]
    return (df.withColumn("_ok", ok).select("*", *cols)
        .withColumn("ts", F.to_timestamp("ts_brut", "dd/MMM/yyyy:HH:mm:ss Z"))
        .withColumn("log_date", F.to_date("ts"))
        .withColumn("statut", F.col("statut").cast("int"))
        .withColumn("octets", F.when(F.col("octets") != "-", F.col("octets").cast("long")))
        .withColumn("temps_reponse_ms", F.col("temps_reponse_ms").cast("int"))
        .withColumn("ip_hash", F.sha2(F.concat(F.lit(sel), F.col("ip")), 256))  # une IP est une donnée personnelle
        .drop("ip", "ts_brut"))
```

Les rejets correspondent à `_ok = false` ou `ts` nul, avec le motif `ligne_log_malformee`. Écriture partitionnée par `ingest_date`. Attendu : **49 809 + 191 = 50 000**.

`regexp_extract` est natif (exécuté dans la JVM) : pas d'UDF, donc pas d'aller-retour JVM ↔ Python.

---

### Étape 6 · Le lanceur YARN (`scripts/lancer_silver.sh`)

Le dossier `/workspace` n'est monté que dans le conteneur `client`, pas dans les NodeManagers. Il faut donc envoyer le code avec `--py-files`. Ça permet aussi au driver d'importer `src.common`.

```bash
#!/bin/bash
# Usage : docker exec -e HADOOP_USER_NAME=etl -e PSEUDO_SALT=xxx client bash /workspace/scripts/lancer_silver.sh J1
set -e
JOUR="${1:?Usage : lancer_silver.sh J1|J2|J3}"
cd /workspace
rm -f /tmp/src.zip && python3 -m zipfile -c /tmp/src.zip src
for job in produits clients commandes logs_web; do
  spark-submit --py-files /tmp/src.zip src/silver/${job}.py --jour "$JOUR"
done
```

Vérifications après exécution :
- interface YARN (port 8088) : les 4 applications en `FINISHED / SUCCEEDED` ;
- History Server (18080) : onglet SQL, plan d'exécution ;
- `hdfs dfs -du -h /silver /rejects` ;
- relancer une deuxième fois : **les comptes ne bougent pas** (preuve du rejeu sans doublon).

---

## 6. Changement de schéma (critère « Excellent »)

Le sujet prévient : « le schéma peut évoluer d'une livraison à l'autre ». Avec la correction du bronze (2.4), une colonne nouvelle arrive en bronze automatiquement, et le silver :
1. **la détecte** (`normaliser()` affiche `[SCHEMA] nouvelles colonnes`) ;
2. **la conserve** dans la colonne `brut` des rejets ;
3. ne casse pas le traitement, puisque le silver sélectionne explicitement ses colonnes.

Lire le bronze **partition par partition** (`filter(ingest_date == jour)`) évite les conflits de schéma entre J1 et J2. Pour lire plusieurs livraisons ensemble (produits, clients), utilisez `option("mergeSchema", "true")` ou `unionByName(..., allowMissingColumns=True)`.

Quand J2 arrivera, si une colonne utile apparaît (une devise ou une remise, par exemple), ajoutez-la à `COLONNES_CONNUES` avec une valeur par défaut pour J1. Documentez ce cas dans le rapport : c'est la démonstration attendue.

---

## 7. Tests pytest

**`tests/conftest.py`**

```python
import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.session.timeZone", "Europe/Paris")
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
         .config("spark.sql.shuffle.partitions", 2)
         .getOrCreate())
    yield s
    s.stop()
```

Cas limites à couvrir (la grille demande « tests sur les cas limites » et, pour « Excellent », « tests sur les règles métier ») :

| Fichier | Tests |
|---|---|
| `test_normalisation.py` | `" fr "`, `"France"`, `"FRA"` → `FR` ; pays inconnu → `null` ; les 4 formats de date + `N/A` + `hier` ; epoch ms ; `"205,16"` → `205.16` |
| `test_commandes.py` | chaque motif de rejet séparément ; une ligne avec 2 motifs donne 2 motifs ; pays vide récupéré via `WH-DE-01` ; `completed` accepté ; doublon exact → 1 propre et 1 doublon ; conflit `CANCELLED`/`COMPLETED` → `CANCELLED` gardé ; **égalité propres + rejets + doublons = total** sur un mini jeu |
| `test_produits_scd2.py` | 1 version → `is_current`, `valid_to` nul ; 3 versions → dates enchaînées sans trou ; delta J2 → l'ancienne version courante est fermée ; même date avec 2 extractions → la plus récente gagne ; **prix applicable à une date donnée** (cas `P00042` au 08/01 puis au 09/01) |
| `test_clients.py` | email en majuscules dédupliqué ; pseudonyme stable (même email → même hash) ; deux sels différents → deux hash différents ; les colonnes `contact_*` et `phone` ont disparu ; email `_at_` → `email_valide = false` |
| `test_logs_web.py` | ligne valide parsée (statut, ms, date au bon fuseau) ; ligne vide et ligne coupée → rejet ; octets `-` → `null` |

Exemple :

```python
from src.silver.commandes import normaliser, regles
from src.common.qualite import appliquer_regles

COLS = ["order_id", "order_ts", "customer_id", "product_id", "quantity", "unit_price_eur",
        "country", "warehouse_id", "channel", "status", "_corrupt_record", "ingest_date", "source_file"]

def ligne(**kw):
    base = dict(order_id="ORD1", order_ts="2026-01-13T14:16:49", customer_id="C0000001",
                product_id="P00042", quantity="2", unit_price_eur="43.62", country="FR",
                warehouse_id="WH-FR-01", channel="web", status="COMPLETED",
                _corrupt_record=None, ingest_date="J1", source_file="f")
    base.update(kw)
    return tuple(base[c] for c in COLS)

def motifs(spark, **kw):
    df = spark.createDataFrame([ligne(**kw)], COLS)
    return appliquer_regles(normaliser(df), regles("2026-01-01", "2026-02-01")).first()["motifs_rejet"]

def test_ligne_valide(spark):
    assert motifs(spark) == []

def test_quantite_texte(spark):
    assert motifs(spark, quantity="2 pcs") == ["quantite_invalide"]

def test_date_2030(spark):
    assert motifs(spark, order_ts="2030-01-29T16:47:53") == ["order_ts_hors_periode"]

def test_pays_recupere_par_entrepot(spark):
    df = spark.createDataFrame([ligne(country="", warehouse_id="WH-DE-02")], COLS)
    assert normaliser(df).first()["country"] == "DE"
```

(Avec `createDataFrame`, une colonne entièrement `None` pose un problème d'inférence de type : passez un schéma `StringType` explicite dans le fichier final.)

Lancer les tests **dans le conteneur** :

```bash
docker exec client bash -c 'cd /workspace && \
  PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/workspace \
  python3 -m pytest -q tests'
```

**`requirements.txt`** (pour la CI et le développement local) :

```
pyspark==3.5.1
pytest
pyyaml
```

---

## 8. CI (première CI du jalon J2) : faite

`.github/workflows/ci.yml` se déclenche sur `master`, sur les branches `feat/**` et `fix/**`, sur chaque Pull Request vers `master`, et à la main (bouton « Run workflow »). Il installe Java 11 et `requirements.txt`, vérifie la syntaxe, le Docker Compose et l'absence de fins de ligne Windows dans les scripts shell, lance **pytest**, puis publie le rapport de tests.

À chaque nouveau job silver, ajoutez ses tests dans `tests/` : la CI les lance automatiquement. Ajoutez ensuite une règle de protection sur `master` (« Require status checks to pass ») pour qu'aucune PR ne soit fusionnée sans tests verts.

---

## 9. Checklist de fin de lot (Definition of Done)

- [x] Bronze corrigé (`_corrupt_record`)
- [ ] J1 rejoué : 56 lignes corrompues, total inchangé
- [ ] `/silver/produits` : 581 versions, 500 produits, SCD2 vérifiée sur `P00042`
- [ ] `/silver/clients` : 5 000 clients, aucune colonne nominative, `email_hash` présent
- [ ] `/silver/commandes` : 98 181 propres, 1 841 rejets, 1 178 doublons, **égalité OK**
- [ ] `/silver/logs_web` : 49 809 propres, 191 rejets
- [ ] Chaque table de `/rejects` contient les valeurs brutes et le motif
- [ ] Rejeu de J1 : comptes identiques
- [ ] Tous les jobs tournent **sur YARN** (visibles dans le port 8088 et le History Server)
- [ ] Table d'audit alimentée à chaque exécution
- [ ] `pytest` vert dans le conteneur **et** dans GitHub Actions
- [ ] Un `explain()` commenté (plan de `appliquer_regles` + broadcast des référentiels) sauvegardé pour le rapport
- [ ] Tableau des règles qualité (4.1) et choix de pseudonymisation (étape 3) rédigés pour le rapport
- [ ] Dès réception de J2 : ingestion bronze, silver J2, vérification de la fermeture des versions SCD2, mesure des `order_id` en double entre J1 et J2, détection d'un éventuel changement de schéma

## 10. Pièges fréquents

| Piège | Symptôme | Parade |
|---|---|---|
| Écraser le dossier qu'on lit | `Cannot overwrite a path that is also being read from` | Recalculer depuis le bronze (produits, clients) ou écrire dans un dossier temporaire puis renommer |
| Oublier `partitionOverwriteMode=dynamic` | Le traitement de J2 efface J1 | Réglé dans `creer_session` |
| Dédupliquer avant de normaliser | Les doublons à la casse près passent | `trim`, `lower`, `upper` d'abord |
| Comparer une date à un `null` | Une règle ne se déclenche pas | Chaque règle teste aussi le `null` explicitement |
| `double` pour les montants | Écarts de quelques centimes dans le chiffre d'affaires du gold | `decimal(12,2)` |
| `count()` à répétition | Le bronze est relu à chaque fois | `persist()` puis `unpersist()` |
| Oublier le fuseau | Commandes du 31/01 à 23 h 30 classées en février | `spark.sql.session.timeZone=Europe/Paris` |
| Sel de pseudonymisation dans Git | Pseudonymisation réversible | Variable d'environnement, `.env` est déjà ignoré |
