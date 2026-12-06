# Dictionnaire de données

Toutes les tables que la plateforme écrit dans HDFS : bronze, silver, rejets, gold, et la table d'audit.
Pour chaque colonne : nom, type, description, et la règle qui la calcule quand elle ne vient pas telle quelle du kit.

- **Types** : ceux que Spark lit dans les fichiers Parquet (`df.printSchema()`), voir [les types](#types).
- **À jour par construction** : les tests `test_dictionnaire_*` (`tests/test_pipeline_local.py` pour le batch, `tests/test_streaming.py` pour le flux) font tourner le pipeline sur une livraison de test, puis comparent chaque table produite à ce document, colonne par colonne et type par type ([tests/dictionnaire.py](../tests/dictionnaire.py)). Une colonne ajoutée, renommée ou retypée sans mise à jour du dictionnaire fait échouer la CI ; une table décrite ici qui n'est plus produite aussi.
- **Noms** : une colonne en anglais vient du kit (`order_id`, `country`…) ; une colonne en français est calculée par le projet (`montant_ligne`, `motif_rejet`…).
- **Heures** : la session Spark est réglée sur `Europe/Paris` (`fuseau` dans `config/pipeline.yaml`). Un `timestamp` est un instant ; il s'affiche à l'heure de Paris.
- Les fichiers bruts du kit sont décrits dans [kit_README.md](kit_README.md#dictionnaire-des-fichiers-bruts).

## Sommaire

| Zone | Table | Une ligne = | Partition | Écrite par | Écriture |
|---|---|---|---|---|---|
| Bronze | [`/bronze/commandes`](#bronzecommandes) | une ligne du CSV reçu | `ingest_date` | job bronze | remplace la partition de la livraison |
| Bronze | [`/bronze/produits`](#bronzeproduits) | une ligne du CSV reçu | `ingest_date` | job bronze | remplace la partition de la livraison |
| Bronze | [`/bronze/clients`](#bronzeclients) | une ligne du CSV reçu | `ingest_date` | job bronze | remplace la partition de la livraison |
| Bronze | [`/bronze/logs_web`](#bronzelogs_web) | une ligne du fichier de logs | `ingest_date` | job bronze | remplace la partition de la livraison |
| Silver | [`/silver/commandes`](#silvercommandes) | une commande (`order_id` unique dans la livraison) | `ingest_date` | job silver | remplace la partition de la livraison |
| Silver | [`/silver/produits`](#silverproduits) | une version d'un produit (SCD type 2) | — | job silver | recalcul complet depuis tout le bronze |
| Silver | [`/silver/clients`](#silverclients) | un client (dernière version), pseudonymisé | — | job silver | recalcul complet depuis tout le bronze |
| Silver | [`/silver/logs_web`](#silverlogs_web) | une requête HTTP | `ingest_date` | job silver | remplace la partition de la livraison |
| Silver | [`/silver/capteurs`](#silvercapteurs) | un événement capteur valide, sans doublon | `batch_id` | job streaming | une partition par micro-lot, remplacée si rejouée |
| Rejets | [`/rejects/commandes`](#rejectscommandes) | une ligne écartée par un contrôle qualité | `ingest_date` | job silver | remplace la partition de la livraison |
| Rejets | [`/rejects/commandes_doublons`](#rejectscommandes_doublons) | une commande en double écartée | `ingest_date` | job silver | remplace la partition de la livraison |
| Rejets | [`/rejects/produits`](#rejectsproduits) | une ligne écartée | `ingest_date` | job silver | recalcul de toutes les livraisons reçues |
| Rejets | [`/rejects/produits_doublons`](#rejectsproduits_doublons) | une version de produit en double écartée | `ingest_date` | job silver | recalcul de toutes les livraisons reçues |
| Rejets | [`/rejects/clients`](#rejectsclients) | une ligne écartée (**données personnelles en clair**) | `ingest_date` | job silver | recalcul de toutes les livraisons reçues |
| Rejets | [`/rejects/clients_doublons`](#rejectsclients_doublons) | une ancienne version d'un client (**données personnelles en clair**) | `ingest_date` | job silver | recalcul de toutes les livraisons reçues |
| Rejets | [`/rejects/logs_web`](#rejectslogs_web) | une ligne de log illisible (**adresse IP en clair**) | `ingest_date` | job silver | remplace la partition de la livraison |
| Rejets | [`/rejects/capteurs`](#rejectscapteurs) | un événement capteur écarté | `batch_id` | job streaming | une partition par micro-lot |
| Gold | [`/gold/dim_date`](#golddim_date) | un jour du calendrier | — | job gold | recalcul complet |
| Gold | [`/gold/dim_produit`](#golddim_produit) | une version d'un produit, plus le produit inconnu | — | job gold | recalcul complet |
| Gold | [`/gold/dim_client`](#golddim_client) | un client | — | job gold | recalcul complet |
| Gold | [`/gold/dim_pays`](#golddim_pays) | un pays | — | job gold | recalcul complet |
| Gold | [`/gold/fait_ventes`](#goldfait_ventes) | une commande silver | `annee_mois` | job gold | recalcul complet |
| Gold | [`/gold/kpi_ca_jour_pays`](#goldkpi_ca_jour_pays) | un jour et un pays | — | job gold | recalcul complet |
| Gold | [`/gold/kpi_top_produits_pays`](#goldkpi_top_produits_pays) | un rang du top 5 d'un pays | — | job gold | recalcul complet |
| Gold | [`/gold/kpi_ca_moyenne_mobile`](#goldkpi_ca_moyenne_mobile) | un jour | — | job gold | recalcul complet |
| Gold | [`/gold/kpi_remise_famille`](#goldkpi_remise_famille) | une famille de produits | — | job gold | recalcul complet |
| Gold | [`/gold/kpi_annulation_canal`](#goldkpi_annulation_canal) | un canal de vente | — | job gold | recalcul complet |
| Gold | [`/gold/kpi_ca_segment`](#goldkpi_ca_segment) | un segment de clients | — | job gold | recalcul complet |
| Gold | [`/gold/kpi_erreurs_web_jour`](#goldkpi_erreurs_web_jour) | un jour de logs | — | job gold | recalcul complet |
| Gold | [`/gold/kpi_incidents_web`](#goldkpi_incidents_web) | une heure de logs | — | job gold | recalcul complet |
| Gold | [`/gold/capteurs_alertes`](#goldcapteurs_alertes) | une mesure au-dessus de son seuil | `batch_id` | job streaming | une partition par micro-lot |
| Gold | [`/gold/capteurs_fenetres`](#goldcapteurs_fenetres) | une minute, une machine, une métrique | `batch_id` | job streaming | une partition par micro-lot |
| Gold | [`/gold/lot6/…`](#goldlot6) | un pays | — | lot 6 | remplacé à chaque comparaison |
| Audit | [`/audit/executions`](#auditexecutions) | une étape d'une exécution de job | — | tous les jobs | ajout |

## Lignage

```mermaid
flowchart LR
  subgraph kit["Livraisons du kit : J1, J2, J3"]
    rc[commandes CSV]; rp[produits CSV]; rcl[clients CSV]; rl[logs web texte]; rcap[capteurs JSON]
  end
  subgraph bronze["/bronze : texte brut, sans perte"]
    bc[commandes]; bp[produits]; bcl[clients]; bl[logs_web]
  end
  subgraph silver["/silver : typé, contrôlé, dédupliqué"]
    sc[commandes]; sp[produits SCD2]; scl[clients pseudonymisés]; sl[logs_web]; scap[capteurs]
  end
  subgraph rejects["/rejects : lignes écartées, avec motif"]
    xc[commandes, commandes_doublons]; xp[produits, produits_doublons]; xcl[clients, clients_doublons]; xl[logs_web]; xcap[capteurs]
  end
  subgraph gold["/gold : modèle en étoile et indicateurs"]
    dims[dim_date, dim_produit, dim_client, dim_pays]; fv[fait_ventes]; kpi[8 tables kpi_*]; cap[capteurs_alertes, capteurs_fenetres]
  end
  rc --> bc --> sc; rp --> bp --> sp; rcl --> bcl --> scl; rl --> bl --> sl
  bc --> xc; bp --> xp; bcl --> xcl; bl --> xl
  rcap -->|landing, streaming| scap; rcap --> xcap; scap --> cap
  sp --> dims; scl --> dims; sc --> fv; dims --> fv; fv --> kpi; dims --> kpi; sl --> kpi
```

Chaque table bronze, silver et gold de ce schéma est aussi une étape de la table d'audit ([`/audit/executions`](#auditexecutions)).

## Types

| Type | Contenu |
|---|---|
| `string` | texte |
| `int` | entier sur 32 bits |
| `bigint` | entier sur 64 bits (compteurs, clés de hachage) |
| `double` | nombre à virgule flottante (mesures, taux, z-scores) |
| `decimal(p,s)` | nombre décimal exact, `p` chiffres dont `s` après la virgule : tous les montants en euros, pour éviter les erreurs d'arrondi. Spark élargit la précision à chaque calcul : `decimal(12,2) × int` donne `decimal(23,2)`, et une somme ajoute 10 chiffres, d'où `decimal(33,2)` dans les indicateurs. Les valeurs restent au centime. |
| `date` | jour, sans heure |
| `timestamp` | instant (date et heure), affiché à l'heure de Paris |
| `boolean` | vrai ou faux |

## Bronze

Le bronze garde chaque livraison telle qu'elle est arrivée ([src/bronze/ingestion.py](../src/bronze/ingestion.py)) :

- **Tout en texte** : aucune conversion, donc aucune valeur perdue. Le typage est fait en silver.
- **Schéma lu dans l'en-tête des fichiers** : une colonne ajoutée dans une livraison ultérieure arrive en bronze sans modifier le code. Le job signale dans son journal les colonnes apparues ou disparues par rapport aux livraisons déjà chargées. Le silver signale les colonnes qu'il ne traite pas encore. Les colonnes listées ici sont celles de J1.
- **Sans perte** : une ligne au mauvais nombre de champs est gardée en entier dans `_corrupt_record`. Le job compare les lignes des fichiers bruts aux lignes écrites ; un écart passe l'étape d'audit en `ECART`.
- **Rejeu sans doublon** : relancer une livraison remplace sa partition `ingest_date`, les autres sont conservées.
- Les capteurs ne passent pas par le bronze : `tools/stream_replay.py` les dépose dans `/landing/capteurs` pour le streaming.

Les quatre tables bronze se terminent par les mêmes colonnes techniques, décrites dans chaque table.

### `/bronze/commandes`

Volume J1 du kit : 101 200 lignes. Toutes les valeurs sont le texte reçu ; les formats rencontrés sont décrits pour expliquer les règles du silver.

| Colonne | Type | Description |
|---|---|---|
| `order_id` | `string` | Identifiant de commande, tel que reçu. |
| `order_ts` | `string` | Date et heure de commande, heure de Paris. Quatre formats reçus : `2026-01-07T14:21:03`, `2026-01-07 14:21:03`, `07/01/2026 14:21:03`, et l'epoch en millisecondes (13 chiffres). |
| `customer_id` | `string` | Identifiant client. Peut être vide. |
| `product_id` | `string` | Identifiant produit, attendu au format `P` suivi de 5 chiffres. |
| `quantity` | `string` | Quantité commandée. Peut être vide, nulle, négative ou non numérique. |
| `unit_price_eur` | `string` | Prix unitaire facturé en euros, après remise. Séparateur décimal point ou virgule (`205,16`). |
| `country` | `string` | Pays de livraison, écrit de plusieurs façons (`FR`, `fr`, `FRA`, `France`…). Peut être vide. |
| `warehouse_id` | `string` | Entrepôt expéditeur, au format `WH-FR-01`. |
| `channel` | `string` | Canal de vente (`web`, `edi`, `commercial`, `partenaire`), casse variable. |
| `status` | `string` | Statut (`COMPLETED`, `SHIPPED`, `CANCELLED`, `RETURNED`), casse variable. |
| `_corrupt_record` | `string` | Ligne brute complète quand elle n'a pas le bon nombre de champs (séparateur `;`, ligne coupée, champs en trop) ; vide sinon. Les autres colonnes sont alors vides ou partielles. |
| `source_file` | `string` | Chemin complet du fichier brut d'où vient la ligne (`hdfs://namenode:8020/raw/J1/commandes/commandes_J1_part-0001.csv`). |
| `ingest_ts` | `timestamp` | Instant de l'ingestion. |
| `ingest_date` | `string` | Livraison d'origine : `J1`, `J2` ou `J3`. Colonne de partition. |

### `/bronze/produits`

Volume J1 du kit : 592 lignes. Une ligne est une version d'un produit : J1 contient tout l'historique, J2 et J3 seulement les nouvelles versions.

| Colonne | Type | Description |
|---|---|---|
| `product_id` | `string` | Identifiant produit, attendu au format `P` suivi de 5 chiffres. |
| `product_name` | `string` | Libellé du produit. |
| `family` | `string` | Famille du produit, casse et espaces variables (`DOMOTIQUE`, ` Domotique`). Peut changer d'une version à l'autre. |
| `category` | `string` | Catégorie du produit. |
| `unit_price_eur` | `string` | Prix catalogue en euros de cette version. |
| `updated_at` | `string` | Date à partir de laquelle la version s'applique (`yyyy-MM-dd` ou `dd/MM/yyyy`). |
| `extracted_at` | `string` | Date et heure de l'extraction depuis le système source. |
| `_corrupt_record` | `string` | Ligne brute complète quand elle n'a pas le bon nombre de champs ; vide sinon. |
| `source_file` | `string` | Chemin complet du fichier brut. |
| `ingest_ts` | `timestamp` | Instant de l'ingestion. |
| `ingest_date` | `string` | Livraison d'origine : `J1`, `J2` ou `J3`. Colonne de partition. |

### `/bronze/clients`

Volume J1 du kit : 5 127 lignes. **Contient des données personnelles** (nom, prénom, e-mail, téléphone) : le silver ne les garde pas.

| Colonne | Type | Description |
|---|---|---|
| `customer_id` | `string` | Identifiant client, attendu au format `C` suivi de 7 chiffres. |
| `company_name` | `string` | Raison sociale. |
| `contact_first_name` | `string` | Prénom du contact. Donnée personnelle. |
| `contact_last_name` | `string` | Nom du contact. Donnée personnelle. |
| `email` | `string` | E-mail du contact, casse et espaces variables, parfois invalide. Donnée personnelle. |
| `phone` | `string` | Téléphone du contact. Donnée personnelle. |
| `country` | `string` | Pays du client, écrit de plusieurs façons. |
| `city` | `string` | Ville. |
| `segment` | `string` | Segment commercial. Peut être vide. |
| `created_at` | `string` | Date de création du client. |
| `updated_at` | `string` | Date et heure de la dernière mise à jour ; plusieurs versions d'un même client peuvent arriver. |
| `_corrupt_record` | `string` | Ligne brute complète quand elle n'a pas le bon nombre de champs ; vide sinon. |
| `source_file` | `string` | Chemin complet du fichier brut. |
| `ingest_ts` | `timestamp` | Instant de l'ingestion. |
| `ingest_date` | `string` | Livraison d'origine : `J1`, `J2` ou `J3`. Colonne de partition. |

### `/bronze/logs_web`

Volume J1 du kit : 50 000 lignes. Les logs ne sont pas découpés en bronze : une ligne de fichier, une ligne de table.

| Colonne | Type | Description |
|---|---|---|
| `value` | `string` | Ligne de log complète, au format Apache *combined* suivi du temps de réponse en millisecondes. L'adresse IP qu'elle contient est une donnée personnelle. |
| `source_file` | `string` | Chemin complet du fichier brut. |
| `ingest_ts` | `timestamp` | Instant de l'ingestion. |
| `ingest_date` | `string` | Livraison d'origine : `J1`, `J2` ou `J3`. Colonne de partition. |

## Silver

Le silver type, contrôle et déduplique ([src/silver](../src/silver)) :

- **Contrôles en un seul passage** : toutes les règles d'une table sont évaluées dans une même projection ; une ligne qui en viole au moins une part dans les rejets, avec la liste de ses motifs.
- **Égalité vérifiée à chaque exécution** : lignes bronze lues = lignes propres + rejets + doublons. Sinon l'étape d'audit passe en `ECART`.
- **Normalisations** ([src/common/normalisation.py](../src/common/normalisation.py)) : espaces retirés et chaîne vide changée en valeur absente, pays ramené au code ISO à 2 lettres, quatre formats d'horodatage, montants en `decimal(12,2)`.
- **Pseudonymisation** : e-mail et adresse IP sont remplacés par un SHA-256 salé. L'empreinte est la même à chaque exécution, ce qui permet encore de relier les lignes d'un même contact ; le sel empêche de retrouver l'e-mail en hachant une liste d'adresses connues. Il vient de la variable `PSEUDO_SALT`, jamais de Git.

### `/silver/commandes`

Une ligne par commande valide. Une commande en double dans une même livraison n'est gardée qu'une fois : le statut le plus avancé gagne (`RETURNED` > `CANCELLED` > `COMPLETED` > `SHIPPED`). Une commande dont le produit ou le client est inconnu des référentiels est gardée et signalée, pas rejetée : le référentiel peut arriver dans une livraison suivante.

| Colonne | Type | Description |
|---|---|---|
| `order_id` | `string` | Identifiant de commande. Unique dans une livraison. |
| `order_ts` | `timestamp` | Date et heure de commande, lue dans l'un des quatre formats reçus, heure de Paris. Comprise dans la période de la livraison (`livraisons` dans `config/pipeline.yaml` : janvier 2026 pour J1). |
| `order_date` | `date` | Jour de `order_ts`. |
| `customer_id` | `string` | Identifiant client. Toujours renseigné. |
| `product_id` | `string` | Identifiant produit, au format `P` suivi de 5 chiffres. |
| `quantity` | `int` | Quantité commandée, strictement positive. |
| `unit_price_eur` | `decimal(12,2)` | Prix unitaire facturé en euros, strictement positif. |
| `montant_ligne` | `decimal(23,2)` | `quantity × unit_price_eur`, en euros. Calculé pour toutes les commandes, annulées comprises ; le gold exclut les annulées du chiffre d'affaires. |
| `country` | `string` | Pays de livraison, code ISO à 2 lettres (10 pays). S'il manque, il est déduit de l'entrepôt (`WH-FR-01` donne `FR`). |
| `warehouse_id` | `string` | Entrepôt expéditeur. |
| `channel` | `string` | Canal de vente, en minuscules : `web`, `edi`, `commercial` ou `partenaire`. |
| `status` | `string` | Statut, en majuscules : `COMPLETED`, `SHIPPED`, `CANCELLED` ou `RETURNED`. |
| `fk_produit_ok` | `boolean` | Vrai si `product_id` existe dans `/silver/produits` (au moins une version). |
| `fk_client_ok` | `boolean` | Vrai si `customer_id` existe dans `/silver/clients`. |
| `flag_quantite_atypique` | `boolean` | Vrai si `quantity` dépasse 200 : la commande est gardée, mais signalée pour contrôle. |
| `ingest_date` | `string` | Livraison d'origine : `J1`, `J2` ou `J3`. Colonne de partition. |

### `/silver/produits`

Historique des produits en SCD type 2 : une ligne par version, avec sa période de validité. La table est recalculée à partir de toutes les livraisons bronze reçues jusqu'au jour traité (J1, puis J1 + J2, puis J1 + J2 + J3). Une même version extraite deux fois n'est gardée qu'une fois : l'extraction la plus récente gagne.

| Colonne | Type | Description |
|---|---|---|
| `product_sk` | `bigint` | Clé de substitution de la version : `xxhash64(product_id, valid_from)`. Stable d'un recalcul à l'autre. Peut être négative. |
| `product_id` | `string` | Identifiant produit (clé métier), au format `P` suivi de 5 chiffres. |
| `product_name` | `string` | Libellé du produit dans cette version. |
| `family` | `string` | Famille, ramenée à l'une des six écritures de référence (`Domotique`, `Distribution électrique`, `Éclairage`, `Automatisme`, `Câblage`, `Sécurité`) ; une famille inconnue est gardée telle quelle. |
| `category` | `string` | Catégorie dans cette version. |
| `unit_price_eur` | `decimal(12,2)` | Prix catalogue en euros de cette version, strictement positif. |
| `valid_from` | `date` | Premier jour de validité de la version (`updated_at` du kit). |
| `valid_to` | `date` | Premier jour de la version suivante, **exclu** ; vide pour la version courante. Une version s'applique donc du `valid_from` inclus au `valid_to` exclu, sans trou ni chevauchement. |
| `is_current` | `boolean` | Vrai pour la version en vigueur aujourd'hui (la dernière). |
| `version` | `int` | Numéro de la version pour ce produit : 1 pour la plus ancienne. |
| `extracted_at` | `timestamp` | Date et heure de l'extraction depuis le système source. |
| `livraison` | `string` | Livraison qui a apporté cette version : `J1`, `J2` ou `J3`. |

### `/silver/clients`

Une ligne par client : sa version la plus récente (`updated_at`). Recalculée à partir de toutes les livraisons reçues. **Pseudonymisée** : le prénom, le nom, le téléphone et l'e-mail en clair ne sont pas repris.

| Colonne | Type | Description |
|---|---|---|
| `customer_id` | `string` | Identifiant client, au format `C` suivi de 7 chiffres. |
| `company_name` | `string` | Raison sociale. |
| `email_hash` | `string` | SHA-256 (64 caractères hexadécimaux) du sel suivi de l'e-mail en minuscules. Permet de relier les lignes d'un même contact sans connaître son e-mail. Vide si l'e-mail est invalide. |
| `email_domaine` | `string` | Partie de l'e-mail après `@` : le domaine de l'entreprise, gardé pour l'analyse. Vide si l'e-mail est invalide. |
| `email_valide` | `boolean` | Vrai si l'e-mail a une forme valide (`nom@domaine.tld`). |
| `country` | `string` | Pays du client, code ISO à 2 lettres ; vide si l'écriture reçue est inconnue. |
| `city` | `string` | Ville. |
| `segment` | `string` | Segment commercial ; `Non renseigné` quand il manque. |
| `created_at` | `date` | Date de création du client. |
| `updated_at` | `timestamp` | Date et heure de la mise à jour retenue. |
| `livraison` | `string` | Livraison qui a apporté cette version : `J1`, `J2` ou `J3`. |

### `/silver/logs_web`

Une ligne par requête HTTP lisible. Pas de déduplication : deux requêtes identiques sont deux événements réels.

| Colonne | Type | Description |
|---|---|---|
| `ip_hash` | `string` | SHA-256 du sel suivi de l'adresse IP du visiteur (donnée personnelle). |
| `ts` | `timestamp` | Instant de la requête : `[07/Jan/2026:14:21:03 +0100]`, ou ISO sans fuseau (heure de Paris). |
| `log_date` | `date` | Jour de `ts`. |
| `methode` | `string` | Méthode HTTP (`GET`, `POST`…). |
| `url` | `string` | Chemin demandé. |
| `protocole` | `string` | Version du protocole (`HTTP/1.1`). |
| `statut` | `int` | Code de réponse HTTP (200, 404, 500…). |
| `octets` | `bigint` | Taille de la réponse en octets ; vide quand le log indique `-`. |
| `referer` | `string` | Page d'origine (`-` si aucune). |
| `user_agent` | `string` | Navigateur ou client HTTP. |
| `temps_reponse_ms` | `int` | Temps de réponse du serveur, en millisecondes. |
| `ingest_date` | `string` | Livraison d'origine : `J1`, `J2` ou `J3`. Colonne de partition. |

### `/silver/capteurs`

Événements capteurs valides, sans doublon, écrits par le job de streaming ([src/streaming](../src/streaming)). Un doublon a le même `event_id` et le même `event_time` ; l'état de déduplication est gardé pendant le watermark (6 minutes, le retard maximal mesuré sur J1 plus une minute de marge). Un événement plus en retard que le watermark est ignoré.

| Colonne | Type | Description |
|---|---|---|
| `event_id` | `string` | Identifiant de l'événement. |
| `sensor_id` | `string` | Identifiant du capteur. |
| `machine_id` | `string` | Machine équipée (`FR-LIM-01-M01`). |
| `site` | `string` | Site industriel (`FR-LIM-01`). |
| `country` | `string` | Pays du site, code à 2 lettres. |
| `metric` | `string` | Grandeur mesurée, en minuscules : `temperature`, `vibration` ou `pression`. |
| `value` | `double` | Valeur mesurée. Une valeur reçue en texte (`"58.14"`, `"58,14"`) est convertie ; `-999` signifie « pas de mesure » et l'événement est rejeté. |
| `unit` | `string` | Unité de la mesure, telle que reçue. |
| `event_time` | `timestamp` | Instant de la mesure, donné par le capteur avec son fuseau. Sert aux fenêtres et au watermark. |
| `arrivee` | `timestamp` | Instant d'arrivée du fichier, lu dans son nom (`capteurs_20260131T080005.jsonl`). |
| `retard_s` | `double` | `arrivee - event_time`, en secondes. |
| `batch_id` | `int` | Numéro du micro-lot qui a écrit la ligne. Colonne de partition : si le job s'arrête avant de valider un micro-lot, il le rejoue au redémarrage et remplace sa partition, sans doublon. |

## Rejets

Chaque ligne écartée garde **toutes ses valeurs brutes**, pour être corrigée et rejouée : une table de rejets a les colonnes de sa table bronze, plus le motif et l'instant du rejet.

Une ligne qui viole plusieurs règles porte tous ses motifs, séparés par `|` (`quantite_invalide|prix_invalide`). Les motifs de chaque table sont listés ci-dessous ; leur nombre par livraison se lit avec `scripts/verifier_silver.py`.

Les rejets clients (nom, e-mail, téléphone) et logs web (adresse IP) contiennent des données personnelles en clair : leurs dossiers sont en `700`, lisibles par le seul utilisateur `etl` (`scripts/lancer_silver.sh`).

### `/rejects/commandes`

Colonnes héritées : toutes celles de [`/bronze/commandes`](#bronzecommandes), dont `ingest_date` (partition).

Motifs : `ligne_malformee` (`_corrupt_record` renseigné), `order_id_manquant`, `order_ts_invalide` (aucun des quatre formats), `order_ts_hors_periode` (hors de la période de la livraison), `client_manquant`, `product_id_invalide`, `quantite_invalide` (absente, non entière ou ≤ 0), `prix_invalide` (absent ou ≤ 0), `pays_inconnu` (pays illisible et entrepôt sans pays), `statut_inconnu`, `canal_inconnu`.

| Colonne | Type | Description |
|---|---|---|
| `motif_rejet` | `string` | Motif(s) du rejet, séparés par `\|`. |
| `rejete_le` | `timestamp` | Instant du rejet (exécution du job silver). |

### `/rejects/commandes_doublons`

Colonnes héritées : toutes celles de [`/bronze/commandes`](#bronzecommandes), dont `ingest_date` (partition).

Les exemplaires écartés d'une commande reçue plusieurs fois dans la même livraison (celui au statut le plus avancé est gardé en silver).

| Colonne | Type | Description |
|---|---|---|
| `motif_rejet` | `string` | Toujours `doublon`. |
| `rejete_le` | `timestamp` | Instant du rejet. |

### `/rejects/produits`

Colonnes héritées : toutes celles de [`/bronze/produits`](#bronzeproduits), dont `ingest_date` (partition).

Motifs : `ligne_malformee`, `product_id_invalide` (absent ou hors format `P` + 5 chiffres), `prix_invalide` (absent ou ≤ 0), `date_version_invalide` (`updated_at` illisible).

| Colonne | Type | Description |
|---|---|---|
| `motif_rejet` | `string` | Motif(s) du rejet, séparés par `\|`. |
| `rejete_le` | `timestamp` | Instant du rejet. |

### `/rejects/produits_doublons`

Colonnes héritées : toutes celles de [`/bronze/produits`](#bronzeproduits), dont `ingest_date` (partition).

Les extractions écartées d'une même version (même `product_id`, même date de version) : la plus récente est gardée en silver.

| Colonne | Type | Description |
|---|---|---|
| `motif_rejet` | `string` | Toujours `doublon`. |
| `rejete_le` | `timestamp` | Instant du rejet. |

### `/rejects/clients`

Colonnes héritées : toutes celles de [`/bronze/clients`](#bronzeclients), dont `ingest_date` (partition). **Données personnelles en clair** : dossier en `700`.

Motifs : `ligne_malformee`, `customer_id_invalide` (absent ou hors format `C` + 7 chiffres).

| Colonne | Type | Description |
|---|---|---|
| `motif_rejet` | `string` | Motif(s) du rejet, séparés par `\|`. |
| `rejete_le` | `timestamp` | Instant du rejet. |

### `/rejects/clients_doublons`

Colonnes héritées : toutes celles de [`/bronze/clients`](#bronzeclients), dont `ingest_date` (partition). **Données personnelles en clair** : dossier en `700`.

Les versions écartées d'un client : seule la mise à jour la plus récente est gardée en silver.

| Colonne | Type | Description |
|---|---|---|
| `motif_rejet` | `string` | Toujours `doublon`. |
| `rejete_le` | `timestamp` | Instant du rejet. |

### `/rejects/logs_web`

Colonnes héritées : toutes celles de [`/bronze/logs_web`](#bronzelogs_web), dont `ingest_date` (partition). **Adresse IP en clair** dans `value` : dossier en `700`.

Motifs : `ligne_log_malformee` (la ligne ne suit pas le format Apache *combined* + temps de réponse), `horodatage_invalide` (format reconnu, date impossible, par exemple le 32 janvier).

| Colonne | Type | Description |
|---|---|---|
| `motif_rejet` | `string` | Motif(s) du rejet, séparés par `\|`. |
| `rejete_le` | `timestamp` | Instant du rejet. |

### `/rejects/capteurs`

Les événements écartés par le streaming, tels que reçus (toutes les valeurs en texte).

Motifs : `ligne_malformee` (JSON coupé ou illisible), `event_id_manquant`, `event_time_invalide`, `machine_manquante`, `metrique_inconnue`, `valeur_absente` (vide, non numérique ou `-999`).

| Colonne | Type | Description |
|---|---|---|
| `event_id` | `string` | Identifiant de l'événement, tel que reçu. |
| `sensor_id` | `string` | Identifiant du capteur, tel que reçu. |
| `machine_id` | `string` | Machine, telle que reçue. |
| `site` | `string` | Site, tel que reçu. |
| `country` | `string` | Pays, tel que reçu. |
| `metric` | `string` | Grandeur mesurée, telle que reçue. |
| `value` | `string` | Valeur, telle que reçue (nombre, texte, vide ou `-999`). |
| `unit` | `string` | Unité, telle que reçue. |
| `event_time` | `string` | Instant de mesure, tel que reçu. |
| `_corrupt_record` | `string` | Ligne JSON complète quand elle est illisible ; vide sinon. |
| `fichier` | `string` | Chemin complet du fichier déposé dans `/landing/capteurs`. |
| `motif_rejet` | `string` | Motif(s) du rejet, séparés par `\|`. |
| `rejete_le` | `timestamp` | Instant du rejet. |
| `batch_id` | `int` | Numéro du micro-lot. Colonne de partition. |

## Gold

Modèle en étoile et indicateurs ([src/gold](../src/gold)), recalculés en entier à chaque exécution à partir du silver : le gold reflète toujours toutes les livraisons reçues.

```mermaid
erDiagram
  fait_ventes }o--|| dim_date : date_key
  fait_ventes }o--|| dim_produit : product_sk
  fait_ventes }o--o| dim_client : customer_id
  fait_ventes }o--o| dim_pays : code_pays
```

La table de faits pointe vers la **version** du produit en vigueur à la date de commande (`product_sk`), pas vers le produit : le prix catalogue d'une vente est celui de cette version.

### `/gold/dim_date`

Calendrier, un jour par ligne du 1er octobre 2025 au 31 décembre 2026 (bornes `gold.calendrier` dans `config/pipeline.yaml`), soit 457 jours.

| Colonne | Type | Description |
|---|---|---|
| `date_key` | `int` | Clé du jour, `yyyyMMdd` (20260107). |
| `date` | `date` | Le jour. |
| `annee` | `int` | Année. |
| `trimestre` | `int` | Trimestre, 1 à 4. |
| `mois` | `int` | Mois, 1 à 12. |
| `annee_mois` | `string` | Mois au format `yyyy-MM`. |
| `semaine_iso` | `int` | Numéro de semaine ISO 8601. |
| `jour` | `int` | Jour du mois, 1 à 31. |
| `jour_semaine` | `int` | Jour de la semaine, 1 = lundi à 7 = dimanche. |
| `nom_jour` | `string` | Nom du jour en français (`lundi`…). |
| `est_weekend` | `boolean` | Vrai le samedi et le dimanche. |

### `/gold/dim_produit`

Les versions de `/silver/produits`, plus un membre « Produit inconnu » (`product_sk = -1`) auquel se rattachent les ventes sans version en vigueur.

| Colonne | Type | Description |
|---|---|---|
| `product_sk` | `bigint` | Clé de la version (`xxhash64(product_id, valid_from)`) ; `-1` pour le produit inconnu. Une clé négative autre que `-1` est une version normale. |
| `product_id` | `string` | Identifiant produit ; `INCONNU` pour le membre `-1`. |
| `product_name` | `string` | Libellé dans cette version ; `Produit inconnu` pour le membre `-1`. |
| `family` | `string` | Famille dans cette version ; `Inconnue` pour le membre `-1`. |
| `category` | `string` | Catégorie dans cette version ; `Inconnue` pour le membre `-1`. |
| `prix_catalogue_eur` | `decimal(12,2)` | Prix catalogue de la version ; vide pour le membre `-1`. |
| `valid_from` | `date` | Premier jour de validité (inclus). |
| `valid_to` | `date` | Premier jour de la version suivante (exclu) ; vide pour la version courante. |
| `is_current` | `boolean` | Vrai pour la version en vigueur. |
| `version` | `int` | Numéro de version (1 = la plus ancienne ; 0 pour le membre `-1`). |

### `/gold/dim_client`

Les clients de `/silver/clients`, sans aucune donnée personnelle.

| Colonne | Type | Description |
|---|---|---|
| `customer_id` | `string` | Identifiant client. |
| `company_name` | `string` | Raison sociale. |
| `segment` | `string` | Segment commercial (`Non renseigné` s'il manque). |
| `code_pays` | `string` | Pays du client, code ISO à 2 lettres. |
| `city` | `string` | Ville. |
| `email_domaine` | `string` | Domaine de l'e-mail du contact. |
| `email_valide` | `boolean` | Vrai si l'e-mail du contact est valide. |
| `created_at` | `date` | Date de création du client. |

### `/gold/dim_pays`

Les 10 pays des données, avec leur zone.

| Colonne | Type | Description |
|---|---|---|
| `code_pays` | `string` | Code ISO 3166-1 à 2 lettres. |
| `nom_pays` | `string` | Nom en français. |
| `zone` | `string` | `UE` ou `Hors UE` (GB, US, CN). |

### `/gold/fait_ventes`

Une ligne par commande de `/silver/commandes`, toutes livraisons confondues (le job vérifie l'égalité des comptes). Partitionnée par mois : les indicateurs filtrent souvent sur une période.

| Colonne | Type | Description |
|---|---|---|
| `order_id` | `string` | Identifiant de commande. |
| `date_key` | `int` | Jour de commande, clé vers `dim_date`. |
| `order_date` | `date` | Jour de commande. |
| `order_ts` | `timestamp` | Date et heure de commande. |
| `product_sk` | `bigint` | Version du produit en vigueur à la date de commande (`valid_from` ≤ `order_date` < `valid_to`), clé vers `dim_produit` ; `-1` si aucune version ne couvre cette date. |
| `product_id` | `string` | Identifiant produit (clé métier). |
| `customer_id` | `string` | Identifiant client, clé vers `dim_client`. |
| `code_pays` | `string` | Pays de livraison, clé vers `dim_pays`. |
| `warehouse_id` | `string` | Entrepôt expéditeur. |
| `channel` | `string` | Canal de vente. |
| `status` | `string` | Statut de la commande. |
| `est_annulee` | `boolean` | Vrai si `status = CANCELLED`. Les commandes annulées sont exclues du chiffre d'affaires. |
| `quantity` | `int` | Quantité commandée. |
| `prix_facture_eur` | `decimal(12,2)` | Prix unitaire facturé (après remise). |
| `prix_catalogue_eur` | `decimal(12,2)` | Prix catalogue de la version en vigueur à la date de commande ; vide si `product_sk = -1`. |
| `montant_ligne` | `decimal(23,2)` | `quantity × prix_facture_eur` : le chiffre d'affaires de la ligne. |
| `montant_catalogue` | `decimal(23,2)` | `quantity × prix_catalogue_eur` : ce que la ligne aurait rapporté au prix catalogue. |
| `client_connu` | `boolean` | Vrai si le client existe dans `dim_client`. |
| `flag_quantite_atypique` | `boolean` | Vrai si la quantité dépasse 200. |
| `annee_mois` | `string` | Mois de commande, `yyyy-MM`. Colonne de partition. |

### `/gold/kpi_ca_jour_pays`

Indicateur 1 : chiffre d'affaires, commandes et panier moyen par jour et par pays. Commandes annulées exclues.

| Colonne | Type | Description |
|---|---|---|
| `order_date` | `date` | Jour. |
| `code_pays` | `string` | Pays de livraison. |
| `ca_eur` | `decimal(33,2)` | Chiffre d'affaires : somme de `montant_ligne`. |
| `nb_commandes` | `bigint` | Nombre de commandes. |
| `quantite` | `bigint` | Quantité totale commandée. |
| `panier_moyen_eur` | `decimal(34,2)` | `ca_eur / nb_commandes`, arrondi au centime. |

### `/gold/kpi_top_produits_pays`

Indicateur 2 : les 5 produits au plus gros chiffre d'affaires dans chaque pays (`gold.top_n`), calculés par une fonction de fenêtre (`row_number` par pays). Commandes annulées exclues ; à chiffre d'affaires égal, le plus petit `product_id` passe devant.

| Colonne | Type | Description |
|---|---|---|
| `code_pays` | `string` | Pays de livraison. |
| `rang` | `int` | Rang dans le pays, 1 à 5. |
| `product_id` | `string` | Identifiant produit. |
| `product_name` | `string` | Libellé de la version courante. |
| `family` | `string` | Famille de la version courante. |
| `ca_eur` | `decimal(33,2)` | Chiffre d'affaires du produit dans le pays, toutes périodes. |
| `quantite` | `bigint` | Quantité totale vendue dans le pays. |

### `/gold/kpi_ca_moyenne_mobile`

Indicateur 3 : chiffre d'affaires quotidien et sa moyenne mobile sur 7 jours (`gold.fenetre_moyenne_mobile`). Tous les jours entre la première et la dernière commande sont présents, même sans vente : la fenêtre de 7 lignes couvre bien 7 jours.

| Colonne | Type | Description |
|---|---|---|
| `order_date` | `date` | Jour. |
| `ca_eur` | `decimal(33,2)` | Chiffre d'affaires du jour, tous pays ; 0 un jour sans vente. |
| `ca_moyenne_mobile_eur` | `decimal(34,2)` | Moyenne de `ca_eur` sur le jour et les 6 précédents ; vide tant que la fenêtre n'a pas 7 jours. |

### `/gold/kpi_remise_famille`

Indicateur 4 : écart entre le prix facturé et le prix catalogue applicable à la date de commande (SCD type 2), par famille. Seules les ventes non annulées qui ont une version en vigueur sont comptées.

| Colonne | Type | Description |
|---|---|---|
| `family` | `string` | Famille, dans la version en vigueur à la date de commande. |
| `ca_catalogue_eur` | `decimal(33,2)` | Somme de `montant_catalogue`. |
| `ca_facture_eur` | `decimal(33,2)` | Somme de `montant_ligne`. |
| `nb_lignes` | `bigint` | Nombre de ventes. |
| `nb_lignes_remisees` | `bigint` | Ventes facturées sous le prix catalogue. |
| `nb_lignes_au_dessus_catalogue` | `bigint` | Ventes facturées au-dessus du prix catalogue. |
| `remise_pct` | `decimal(35,2)` | Remise moyenne en % : `(1 - ca_facture_eur / ca_catalogue_eur) × 100`. Négative si la famille est vendue au-dessus du catalogue. |

### `/gold/kpi_annulation_canal`

Indicateur 5 : taux d'annulation et de retour par canal de vente. Toutes les commandes comptent, annulées comprises.

| Colonne | Type | Description |
|---|---|---|
| `channel` | `string` | Canal de vente. |
| `nb_commandes` | `bigint` | Nombre de commandes, tous statuts. |
| `taux_annulation_pct` | `double` | Part des commandes `CANCELLED`, en %. |
| `taux_retour_pct` | `double` | Part des commandes `RETURNED`, en %. |

### `/gold/kpi_ca_segment`

Indicateur 6 : chiffre d'affaires par segment de clients. Commandes annulées exclues.

| Colonne | Type | Description |
|---|---|---|
| `segment` | `string` | Segment du client ; `Client inconnu` si le client n'est pas dans `dim_client`. |
| `ca_eur` | `decimal(33,2)` | Chiffre d'affaires du segment. |
| `nb_commandes` | `bigint` | Nombre de commandes. |
| `nb_clients` | `bigint` | Nombre de clients distincts ayant commandé. |

### `/gold/kpi_erreurs_web_jour`

Indicateur 7 : erreurs 404 et 500 du site par jour.

| Colonne | Type | Description |
|---|---|---|
| `log_date` | `date` | Jour. |
| `nb_requetes` | `bigint` | Nombre de requêtes. |
| `nb_404` | `bigint` | Requêtes en erreur 404 (page introuvable). |
| `nb_500` | `bigint` | Requêtes en erreur 500. |
| `nb_5xx` | `bigint` | Requêtes en erreur serveur (statut ≥ 500). |
| `temps_moyen_ms` | `double` | Temps de réponse moyen, en millisecondes. |
| `taux_404_pct` | `double` | `nb_404 / nb_requetes`, en %. |
| `taux_500_pct` | `double` | `nb_500 / nb_requetes`, en %. |

### `/gold/kpi_incidents_web`

Indicateur 8 : détection d'incidents heure par heure. Une heure est un incident quand son taux d'erreurs 5xx **et** son temps de réponse sont tous deux anormaux (z-score > 3 par rapport à toutes les heures) et qu'elle compte au moins 5 erreurs 5xx (`gold.incident`), ce qui évite les fausses alertes des heures creuses.

| Colonne | Type | Description |
|---|---|---|
| `heure` | `timestamp` | Début de l'heure. |
| `nb_requetes` | `bigint` | Nombre de requêtes dans l'heure. |
| `nb_5xx` | `bigint` | Requêtes en erreur serveur (statut ≥ 500). |
| `taux_5xx_pct` | `double` | `nb_5xx / nb_requetes`, en %. |
| `temps_moyen_ms` | `double` | Temps de réponse moyen de l'heure, en millisecondes. |
| `z_taux_5xx` | `double` | Écart du taux 5xx à sa moyenne, en nombre d'écarts-types. |
| `z_temps` | `double` | Écart du temps de réponse à sa moyenne, en nombre d'écarts-types. |
| `est_incident` | `boolean` | Vrai si `z_taux_5xx > 3`, `z_temps > 3` et `nb_5xx ≥ 5`. |

### `/gold/capteurs_alertes`

Une ligne par mesure au-dessus de son seuil (`streaming.seuils` : température > 85 °C, vibration > 12 mm/s, pression > 8 bar), parmi les événements dédupliqués.

| Colonne | Type | Description |
|---|---|---|
| `event_id` | `string` | Identifiant de l'événement. |
| `machine_id` | `string` | Machine concernée. |
| `site` | `string` | Site. |
| `country` | `string` | Pays du site. |
| `metric` | `string` | Grandeur mesurée. |
| `value` | `double` | Valeur mesurée. |
| `seuil` | `double` | Seuil dépassé. |
| `unit` | `string` | Unité. |
| `event_time` | `timestamp` | Instant de la mesure. |
| `arrivee` | `timestamp` | Instant d'arrivée du fichier. |
| `batch_id` | `int` | Numéro du micro-lot. Colonne de partition. |

### `/gold/capteurs_fenetres`

Agrégats par fenêtre fixe d'une minute (`streaming.fenetre`), par site, machine et métrique, sur les événements dédupliqués. Une fenêtre n'est écrite qu'une fois close, quand le watermark l'a dépassée : ses chiffres ne changent plus.

| Colonne | Type | Description |
|---|---|---|
| `debut` | `timestamp` | Début de la fenêtre (inclus). |
| `fin` | `timestamp` | Fin de la fenêtre (exclue). |
| `site` | `string` | Site. |
| `machine_id` | `string` | Machine. |
| `metric` | `string` | Grandeur mesurée. |
| `nb_mesures` | `bigint` | Nombre de mesures dans la fenêtre. |
| `moyenne` | `double` | Moyenne des valeurs, arrondie à 2 décimales (calculée en décimal : le résultat ne dépend pas de l'ordre d'arrivée). |
| `minimum` | `double` | Plus petite valeur. |
| `maximum` | `double` | Plus grande valeur. |
| `nb_depassements` | `bigint` | Mesures au-dessus du seuil de la métrique. |
| `batch_id` | `int` | Numéro du micro-lot. Colonne de partition. |

### `/gold/lot6`

Sorties de la comparaison MapReduce contre Spark (lot 6, `scripts/lancer_lot6.sh`) : le chiffre d'affaires par pays d'une livraison, calculé deux fois. Hors du modèle en étoile ; chaque comparaison remplace les sorties précédentes.

- `/gold/lot6/ca_pays_mapreduce` : fichiers texte de Hadoop Streaming, une ligne `pays<TAB>chiffre d'affaires` par pays.
- `/gold/lot6/ca_pays_spark_raw` et `/gold/lot6/ca_pays_spark_bronze` : le même calcul avec Spark, depuis les CSV bruts ou depuis le bronze, en Parquet :

| Colonne | Type | Description |
|---|---|---|
| `pays` | `string` | Pays de livraison, code ISO à 2 lettres. |
| `ca_eur` | `decimal(38,2)` | Chiffre d'affaires des commandes valides non annulées. |

## Audit

### `/audit/executions`

Une ligne par étape de chaque exécution d'un job : une table pour bronze et silver, une table écrite pour gold, le flux pour le streaming ([src/common/audit.py](../src/common/audit.py)). Les lignes sont ajoutées à la fin de chaque job, même en échec. Lecture : `scripts/consulter_audit.py` (voir le [runbook](RUNBOOK.md#3-vérifier-une-exécution)).

| Colonne | Type | Description |
|---|---|---|
| `app_id` | `string` | Identifiant de l'application Spark (`application_…`), le même que dans YARN et le History Server : il relie l'audit aux journaux d'exécution. Une exécution = un `app_id`. |
| `environnement` | `string` | `cluster` ou `local`. |
| `job` | `string` | `bronze`, `silver`, `gold`, `streaming` ou `exemple`. |
| `etape` | `string` | Table traitée (`commandes`, `dim_produit`…) ou `capteurs` pour le streaming. |
| `jour` | `string` | Livraison traitée (`J1`, `J2`, `J3`) ; `toutes` pour le gold, `flux` pour le streaming. |
| `debut` | `timestamp` | Début de l'étape. |
| `fin` | `timestamp` | Fin de l'étape. |
| `duree_s` | `double` | Durée de l'étape, en secondes. |
| `statut` | `string` | `OK` ; `ECART` (l'étape a tourné mais un contrôle a échoué, par exemple lues ≠ propres + rejets + doublons) ; `ERREUR` (exception) ; `ARRET` (flux arrêté volontairement). |
| `lignes_lues` | `bigint` | Lignes lues en entrée ; vide quand l'étape n'en lit pas. |
| `lignes_ecrites` | `bigint` | Lignes écrites dans la table cible. |
| `lignes_rejetees` | `bigint` | Lignes envoyées dans les rejets (silver, streaming). |
| `lignes_doublons` | `bigint` | Doublons écartés (silver). |
| `message` | `string` | Détail : lignes mal formées en bronze, raison d'un écart, message d'erreur. |
| `journal` | `string` | Chemin du fichier journal de l'exécution (`logs/<job>_<yyyyMMdd-HHmmss>.log`). |
