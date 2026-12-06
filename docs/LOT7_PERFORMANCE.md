# Lot 7 · Performance

Benchmark d'une version naïve contre une version optimisée sur un même indicateur (format, partitionnement, skew corrigé par deux méthodes, cache, compression), puis comparaison réplication 3 contre erasure coding (volume physique, tolérance aux pannes, coût).

Tous les chiffres de ce document sont repris de [`lot7/benchmark.md`](lot7/benchmark.md), généré à partir de [`lot7/resultats.json`](lot7/resultats.json), et des sorties HDFS de [`lot7/ec/`](lot7/ec/) : aucun ne vient d'une sortie de console non conservée.

## En bref

| | Version naïve | Version optimisée | Gain |
|---|---:|---:|---:|
| Durée (médiane de 3) | 33,1 s | 1,9 s | **x17,9** (−94 %) |
| Octets lus | 3 545 Mo | 21,6 Mo | ÷164 |
| Shuffle écrit | 69,5 Mo | 0,5 Mo | ÷139 |
| Tâches | 1 320 | 9 | |
| Stockage du jeu (avant réplication) | 1 772 Mo (CSV) | 229 Mo (Parquet zstd par mois) | ÷7,7 |
| Résultat | | identique | vérifié à chaque exécution |

Les leviers, du plus utile au moins utile (on retire un levier de la version optimisée et on mesure ce qui se perd) :

| Rang | Levier | Ce qu'il apporte à la version optimisée | Pourquoi |
|---:|---|---:|---|
| 1 | Format Parquet | x7,1 | le CSV oblige à lire et analyser 1,7 Go de texte ; Parquet ne lit que 6 colonnes sur 11 |
| 2 | Broadcast de la table de versions (skew) | x1,6 | plus de shuffle des 4,7 M de commandes, donc plus de partition chaude |
| 3 | Partitionnement par mois | x1,4 | la requête porte sur un trimestre : 3 dossiers lus sur 12 |
| 4 | AQE | ≈ 0 (+3 %) | redondant avec les 16 partitions de shuffle (et inversement) : chacun compense l'absence de l'autre |
| 5 | 16 partitions de shuffle | ≈ 0 (+3 %) | idem ; seul face à 200 partitions sans AQE, il fait gagner x2,0 (parcours cumulé) |
| 6 | Compression zstd | coûte 10 % (0,17 s) | choisi pour le stockage (−18 % contre snappy), pas pour la vitesse, voir plus bas |

Réplication 3 contre erasure coding XOR-2-1 sur les mêmes fichiers : **3,00 contre 1,50 octet disque par octet utile**. Avec un DataNode arrêté, les deux restent lisibles ; avec deux DataNodes arrêtés, la réplication 3 lit encore, XOR-2-1 ne lit plus. RS-6-3, la politique de production, est refusée par notre cluster de 3 DataNodes.

## 1. Méthode

### L'indicateur mesuré

**Top 5 des produits par pays en chiffre d'affaires sur un trimestre, avec le prix catalogue applicable à la date de commande** ([`src/performance/indicateur.py`](../src/performance/indicateur.py)). C'est l'indicateur n°2 du gold (`top_produits_par_pays`, lot 4) précédé de la jointure de `fait_ventes` avec l'historique des prix (SCD type 2). Il a été choisi parce qu'il réunit tout ce que le lot doit tester :

- un filtre sur une période (le partitionnement par date peut servir) ;
- une jointure sur `product_id`, la clé déséquilibrée du sujet (« produit très fréquent ») ;
- une condition de jointure sur un intervalle de dates (`valid_from <= order_date < valid_to`), en plus de l'égalité des produits : la version de prix dépend de la date de chaque commande ;
- une fonction de fenêtre (`row_number` par pays) et plusieurs agrégats.

Tous les scénarios calculent exactement le même résultat : seule la façon de stocker, de lire ou de joindre change. Le benchmark compare, à chaque exécution, les lignes rendues à celles de la version naïve (sommes en `decimal`, donc comparaison exacte). Les 39 scénarios × 3 exécutions donnent un résultat identique.

### Le jeu de mesure

20 000 000 de commandes générées à graine fixe ([`src/performance/jeu.py`](../src/performance/jeu.py), réglages dans `config/pipeline.yaml`, section `performance`), avec les colonnes du silver :

- 12 mois (2026), 10 pays, 600 produits, 866 versions de prix (un produit sur trois change de prix dans l'année) ;
- **produit chaud P00042 : 30 % des commandes**, le reste suit une loi en puissance (P00001 à P00003 sont aussi « chauds ») ;
- même graine = mêmes lignes, quel que soit le nombre de partitions (testé dans `tests/test_performance.py`).

Pourquoi un jeu synthétique et pas le silver ? L'échantillon J1 du kit compte 101 200 commandes : à ce volume, tout s'exécute en 1 à 2 s et les frais fixes de Spark masquent les effets. Le sujet annonce 10 à 50 M de commandes : 20 M est dans la fourchette et tient dans notre cluster. Le jeu est écrit sous 9 formes (CSV, Parquet avec 4 compressions, ORC, partitionné ou non) sous `/tmp/bench7` : les vraies zones `/raw`, `/bronze`, `/silver` et `/gold` ne sont pas touchées. Chaque forme est relue et comptée (20 000 000 lignes partout) avant toute mesure. L'option `--source silver --facteur N` relance le même benchmark sur le vrai silver multiplié N fois.

### Le protocole

- **Sur YARN** : 2 exécuteurs de 1 cœur et 768 Mo (`docker/conf/spark-defaults.conf`), comme les traitements des autres lots.
- **Un seul paramètre change à la fois** par rapport à sa référence ([`src/performance/scenarios.py`](../src/performance/scenarios.py)). Tous les réglages Spark SQL sont remis à leur valeur de base avant chaque scénario : rien ne « fuit » d'un scénario au suivant.
- **Version naïve** : CSV avec types devinés (`inferSchema`), jointure sort-merge, 200 partitions de shuffle (défaut de Spark), sans cache. AQE et le broadcast automatique sont désactivés pour isoler les effets : sinon Spark 3.5 corrigerait seul une partie des problèmes mesurés, sans qu'on sache lesquels.
- **3 exécutions par scénario, médiane retenue**, minimum et maximum publiés. Les scénarios tournent **tour par tour** (les 39, puis encore les 39, puis encore) : une dérive du cluster (cache, autre charge) touche tous les scénarios, pas un seul.
- **Métriques** : durée de l'action, plus les compteurs des stages lus dans l'API REST de Spark (octets et lignes lus, shuffle, débord disque, durée de la tâche la plus longue et de la tâche médiane du stage principal), voir [`src/performance/mesure.py`](../src/performance/mesure.py).
- Quatre séries : chaque levier seul contre sa référence ; les leviers ajoutés un à un (parcours cumulé) ; la version optimisée privée d'un levier (classement par impact) ; le cache.

## 2. Les leviers un par un

### Format

| Scénario | Médiane | Lu | Stocké | Ce qui se passe |
|---|---:|---:|---:|---|
| CSV, types devinés (naïf) | 33,1 s | 3 545 Mo | 1 772 Mo | `inferSchema` lit tout le CSV une première fois pour deviner les types : 2 × 1 772 Mo |
| CSV, schéma explicite | 15,9 s (−52 %) | 1 772 Mo | 1 772 Mo | une seule lecture, mais il faut toujours analyser chaque ligne de texte |
| Parquet snappy | 5,7 s (−83 %) | 116 Mo | 420 Mo | format colonne : seules les 7 colonnes utiles sur 11 sont lues (pas `order_id`, `customer_id`…) |
| ORC snappy | 5,6 s (−83 %) | 162 Mo | 369 Mo | même principe, même vitesse ici |

**Choix : Parquet.** Même vitesse qu'ORC sur cette requête, mais c'est le format natif de Spark (lecteur vectorisé), celui du reste de la plateforme (bronze, silver, gold), et il lit 28 % d'octets de moins pour cette requête. Si on devait garder du CSV, le schéma explicite divise déjà le temps par 2 : c'est ce que fait le silver avec ses schémas explicites (lot 3).

### Compression (Parquet)

| Compression | Stocké | Écriture | Lecture de la requête (Parquet non partitionné) |
|---|---:|---:|---:|
| aucune | 689 Mo | 28,4 s | 5,5 s |
| snappy (défaut) | 420 Mo | 35,9 s | 5,7 s |
| gzip | 327 Mo | 37,6 s | 6,0 s |
| **zstd** | **282 Mo** | 28,4 s | 6,1 s |

À la lecture, la compression ne change presque rien ici (5,5 à 6,1 s, écarts du même ordre que le bruit) : notre cluster tient sur un seul disque SSD et les fichiers relus sont dans le cache du système, donc on paie le temps de décompression (CPU) sans gagner sur les entrées-sorties. Sur un vrai cluster, où les octets traversent le réseau et des disques durs, moins d'octets lus jouerait en faveur de la compression forte.

**Choix : zstd** pour la version optimisée. Mesuré sur la version optimisée elle-même : zstd stocke 18 % de moins que snappy (229 Mo contre 278 Mo) et coûte 0,17 s (+10 %) à la lecture. Le stockage se paie en continu et trois fois (réplication), la requête dure moins de 2 s : on accepte ce coût. Pour une table relue en boucle (un tableau de bord rafraîchi chaque minute), snappy serait le bon choix. gzip est écarté : plus gros et plus lent que zstd.

### Partitionnement du stockage

| Scénario | Médiane | Lu | Lignes lues | Fichiers |
|---|---:|---:|---:|---:|
| Parquet non partitionné | 5,7 s | 116 Mo | 20 000 866 | 17 |
| Partitionné par mois, petits fichiers | 4,3 s (−23 %) | 25,6 Mo | 4 933 297 | 192 |
| **Partitionné par mois, un fichier par mois** | 4,4 s (−22 %) | 23,8 Mo | 4 933 297 | **12** |

La requête porte sur un trimestre : grâce au filtre sur `annee_mois`, Spark ne lit que 3 dossiers sur 12 (`PartitionFilters` dans le plan, voir § 4), donc un quart des lignes. Sans partitionnement, les statistiques Parquet (min/max par groupe de lignes) ne permettent d'écarter aucun bloc, car chaque fichier couvre toute l'année.

Écrire sans regrouper (`partitionBy` seul) produit 16 fichiers par mois, un par tâche d'écriture : 192 fichiers de 2 Mo. Sur cette requête, cela ne coûte rien en temps, mais c'est 16 fois plus d'objets pour le NameNode (chaque fichier et chaque bloc occupe sa mémoire) et une écriture plus lente (43,3 s contre 40,0 s). **Choix : `repartition("annee_mois")` avant l'écriture**, un fichier par mois. À plus grand volume, on viserait des fichiers de 128 à 512 Mo (la taille d'un bloc HDFS ou plus).

### Partitions de shuffle

Même requête (Parquet, jointure sort-merge), seul `spark.sql.shuffle.partitions` change :

| Partitions | 2 | 4 | 8 | **16** | 32 | 64 | 200 (défaut) | AQE regroupe les 200 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Médiane | 4,0 s | 3,7 s | 3,4 s | **3,0 s** | 3,4 s | 3,9 s | 4,8 s | 3,0 s |
| Tâches | 14 | 22 | 38 | 70 | 134 | 248 | 656 | 12 |

La courbe est en U. Avec 200 partitions, on lance 656 tâches pour 69 Mo de shuffle (0,35 Mo par partition) : le coût de planification de chaque tâche domine. Avec 2 ou 4, les partitions sont grosses et la partition chaude devient énorme (tâche la plus longue : 1,55 s à 4 partitions). **16 est le minimum mesuré** : environ 5 Mo par partition et 8 partitions par cœur (2 cœurs). C'est aussi la valeur déjà utilisée par le pipeline (`spark.shuffle_partitions: 16` dans `config/cluster.yaml`) : le lot 7 la justifie par la mesure.

AQE, laissé libre de regrouper les 200 partitions, atteint le même temps (3,0 s) sans réglage. **Choix : 16 partitions et AQE activé.** Les deux sont redondants sur ce volume (le retrait de l'un ou de l'autre ne coûte rien, voir le classement), mais 16 est une valeur fixe calée sur ce cluster et ce volume : AQE la corrige si le volume change. C'est le filet de sécurité.

### Déséquilibre de clé (skew)

**Diagnostic** ([`src/performance/diagnostic.py`](../src/performance/diagnostic.py)), sur les 4 687 080 lignes qui entrent dans la jointure :

| Mesure | Valeur |
|---|---:|
| Part du produit P00042 | 30,2 % des lignes |
| Ratio max / médiane **par clé** | **365** (1 415 000 lignes contre 3 876 pour un produit médian) |
| Clés chaudes (plus de 10 × la médiane) | P00042, P00001, P00002, P00003 |
| Ratio max / médiane **par partition** (200 partitions, après redistribution par `product_id`) | **99,5** (1 432 981 lignes contre 14 402) |
| Tâche la plus longue / tâche médiane du stage de jointure (mesuré, `format_parquet`) | 0,94 s / 0,01 s |

Le ratio par partition est celui qui compte : c'est ce que reçoit réellement chaque tâche de la jointure sort-merge, qui envoie toutes les lignes d'un même produit dans la même partition.

**Correction, deux méthodes (plus AQE)**, toutes sur Parquet avec 200 partitions, contre `format_parquet` (5,7 s) :

| Méthode | Médiane | Shuffle écrit | Tâches | Tâche max / médiane | Effet |
|---|---:|---:|---:|---:|---|
| Sans correction (sort-merge) | 5,7 s | 68,6 Mo | 656 | 0,94 / 0,01 s | une tâche porte P00042 entier |
| **1. Broadcast** de la table de versions | **3,8 s (−32 %)** | **1,3 Mo** | 656 | 0,94 / 0,86 s (*) | les commandes ne sont plus redistribuées : plus de partition chaude |
| **2. Salage** des 4 clés chaudes (64 sous-clés) | 6,5 s (+14 %) | 73,4 Mo | 856 | **0,07 / 0,01 s** | le déséquilibre a disparu (ratio 99,5 → 5,3), mais le calcul est plus cher |
| 3. AQE, réglages par défaut | 5,1 s | 68,6 Mo | 656 | 0,70 / 0,01 s | ne découpe pas (voir § 4) : l'écart de temps n'est pas dû au skew |
| 3 bis. AQE forcé (`forceOptimizeSkewedJoin`) | 5,8 s (+2 %) | 69,3 Mo | 859 | 0,18 / 0,01 s | découpe la partition chaude, au prix d'un shuffle de plus |

(*) Avec le broadcast, le stage principal est la lecture, dont les tâches sont égales : il n'y a plus de stage de jointure déséquilibré.

**Pourquoi le salage corrige le déséquilibre sans faire gagner de temps ici.** Avec 2 cœurs, un stage dure au moins `max(tâche la plus longue, somme des tâches / nombre de cœurs)`. Sans correction : `max(0,94 s ; ~2,9 s / 2)`, soit environ 1,5 s. La tâche chaude se déroule pendant que l'autre cœur traite les 199 autres partitions : elle est masquée. Le salage supprime cette tâche longue, mais ajoute 200 tâches, l'explosion de la table de versions (64 copies pour chaque clé chaude) et 5 Mo de shuffle : le total augmente. Sur un cluster de 50 cœurs, la somme divisée par 50 deviendrait négligeable, la tâche chaude fixerait seule la durée du stage et le salage gagnerait. Refait avec 3 exécuteurs au lieu de 2 ([`lot7/3_coeurs/`](lot7/3_coeurs/benchmark.md)), le constat est le même : broadcast −20 %, salage +36 %.

**Choix : le broadcast**, possible parce que la table de versions est petite (866 lignes, 2 Mo en mémoire). C'est la méthode déjà utilisée par le silver et le gold sur P00042 (`src/silver/commandes.py`, `src/gold/faits.py`). Le salage reste la méthode à connaître quand les deux côtés de la jointure sont gros (broadcast impossible) et que le cluster a beaucoup de cœurs. Le calcul du facteur de salage est automatique : autant de sous-clés qu'il en faut pour qu'une sous-clé pèse une partition médiane, plafonné à 64 pour borner la duplication de la petite table.

### Cache

Une même base (commandes jointes aux versions) est lue par 3 calculs (top N par pays, CA par famille, CA par mois), ou par un seul. On compare une base bon marché à recalculer (Parquet, broadcast) et une base coûteuse (CSV, 1,7 Go à analyser) :

| Base | Calculs | Sans cache | Avec cache | Effet du cache |
|---|---:|---:|---:|---:|
| coûteuse (CSV) | 3 | 36,4 s | 20,7 s | **−43 %** : la base n'est lue qu'une fois au lieu de 3 (5 317 Mo lus → 2 013 Mo) |
| coûteuse (CSV) | 1 | 13,3 s | 18,8 s | +41 % : on paie la mise en cache pour rien |
| bon marché (Parquet) | 3 | 5,1 s | 9,3 s | +84 % : relire 116 Mo de Parquet coûte moins cher que construire le cache |
| bon marché (Parquet) | 1 | 2,1 s | 7,7 s | +269 % |

**Règle : on met en cache une base seulement si elle est relue plusieurs fois ET coûteuse à recalculer.** La version optimisée produit une seule sortie à partir d'une lecture Parquet bon marché : elle n'a **pas** de cache, et la mesure le justifie. C'est en revanche le cas du silver (lot 3), où la table taguée par les contrôles qualité, issue du bronze, alimente trois sorties (lignes propres, rejets, doublons) : elle y est mise en cache (`persist`).

## 3. Parcours cumulé

Les leviers retenus ajoutés un à un :

| Étape | Médiane | Contre l'étape précédente | Contre la version naïve | Lu |
|---|---:|---:|---:|---:|
| Version naïve | 33,1 s | | | 3 545 Mo |
| + format Parquet | 5,7 s | −83 % (x5,9) | x5,9 | 116 Mo |
| + partitionnement par mois | 4,4 s | −22 % (x1,3) | x7,5 | 23,8 Mo |
| + broadcast (skew) | 3,6 s | −18 % (x1,2) | x9,1 | 23,8 Mo |
| + 16 partitions de shuffle | 1,8 s | −50 % (x2,0) | x18,2 | 23,8 Mo |
| + compression zstd | 1,9 s | +2 % | x17,8 | 21,6 Mo |
| + AQE = **version optimisée** | **1,9 s** | −1 % | **x17,9** | 21,6 Mo |

Le gain d'un levier dépend de ceux qui sont déjà là : les 16 partitions font gagner x2,0 une fois la lecture devenue rapide (il ne reste presque que le coût des 655 tâches), alors qu'AQE n'apporte plus rien derrière elles. C'est pourquoi le classement par impact se fait par retrait depuis la version optimisée, pas par ordre d'ajout.

## 4. Trois plans d'exécution commentés

Les plans complets sont dans [`lot7/explain/`](lot7/explain/) (sortie de `explain("formatted")`, enregistrée par le benchmark après exécution).

### Version naïve ([`naif.txt`](lot7/explain/naif.txt))

```
* SortMergeJoin LeftOuter (12)
:- * Sort (5)
:  +- Exchange (4)                      ← les 4,7 M de commandes redistribuées par product_id
:     +- * Project (3)                  ← cast(unit_price_eur as decimal(12,2)) : inferSchema a deviné double
:        +- * Filter (2)
:           +- Scan csv  (1)            ← PushedFilters présents, mais le CSV doit tout lire et analyser
+- * Sort (11)
   +- Exchange (10)                     ← la table de versions redistribuée aussi
      +- ... Scan parquet (6)
```

- `Scan csv` : les filtres sont « poussés », mais un fichier texte n'a ni colonnes séparées ni statistiques ; le filtre évite seulement de construire les lignes écartées, il faut lire et découper chaque ligne. `ReadSchema` montre `unit_price_eur:double` : le type deviné n'est pas le bon et le `Project (3)` doit le convertir.
- Deux `Exchange` avant la jointure : les deux côtés sont redistribués par `product_id`. C'est là que naît le skew : 30 % des commandes partent vers la même partition.
- `SortMergeJoin` : chaque partition est triée puis fusionnée. La condition sur les dates (`valid_from <= order_date < coalesce(valid_to, 9999-12-31)`) est appliquée après la fusion.
- L'agrégat (`HashAggregate (14)`, `(15)`) vient après la jointure, sur les 4,7 M de lignes.

### Version optimisée ([`optimise.txt`](lot7/explain/optimise.txt))

```
AdaptiveSparkPlan (50)
+- == Final Plan ==
   ...
   +- AQEShuffleRead (16) coalesced                   ← AQE a regroupé les partitions de shuffle
      +- ShuffleQueryStage (15), Statistics(sizeInBytes=1968.8 KiB, rowCount=1.80E+4)
         +- Exchange (14) hashpartitioning(country, product_id, 16)
            +- * HashAggregate (13)                     ← agrégat partiel AVANT le shuffle
               +- * BroadcastHashJoin LeftOuter BuildRight (11)
                  :- ... Scan parquet (1)
                  :      PartitionFilters: [(annee_mois >= 2026-01), (annee_mois <= 2026-03)]
                  :      ReadSchema: struct<order_date, product_id, quantity, unit_price_eur, country, status>
                  +- BroadcastQueryStage (10), Statistics(sizeInBytes=2.0 MiB, rowCount=866)
```

- `PartitionFilters` sur `annee_mois` : seuls les dossiers de janvier à mars sont listés et lus (élagage de partitions). `ReadSchema` : 6 colonnes seulement, aux bons types (pas de conversion).
- `BroadcastHashJoin ... BuildRight` : la table de versions (866 lignes, 2 Mo) est envoyée à chaque exécuteur ; les commandes ne bougent pas. Il n'y a plus d'`Exchange` avant la jointure, donc plus de skew possible.
- Conséquence moins visible, mais décisive : la jointure et l'agrégat partiel (`HashAggregate (13)`) se font dans le même stage. Le shuffle qui suit ne transporte plus que **18 000 lignes pré-agrégées (1,9 Mio)** au lieu de 4,7 M de lignes (286 Mio en mémoire dans la version sort-merge).
- `AdaptiveSparkPlan` / `AQEShuffleRead coalesced` : AQE a mesuré les shuffles pendant l'exécution et regroupé les petites partitions : 9 tâches au total, contre 1 320 pour la version naïve.

### Skew : pourquoi AQE ne découpe pas, sauf si on l'y force ([`skew_aqe.txt`](lot7/explain/skew_aqe.txt), [`skew_aqe_force.txt`](lot7/explain/skew_aqe_force.txt))

AQE sait découper une partition déséquilibrée d'une jointure sort-merge. Avec les seuils réglés pour notre volume (`skewedPartitionThresholdInBytes = 8MB`), la partition de P00042 est bien au-dessus des seuils. Pourtant, le plan final de `skew_aqe` reste une jointure ordinaire :

```
* HashAggregate (17)                    ← l'agrégat suit la jointure sans Exchange :
+- * Project (16)                         il réutilise le partitionnement par product_id
   +- * SortMergeJoin LeftOuter (15)    ← pas de « skew=true »
      :- ShuffleQueryStage (6), Statistics(sizeInBytes=286.1 MiB, rowCount=4.69E+6)
```

Le `groupBy(country, product_id)` qui suit la jointure profite de ce que les données sont déjà partitionnées par `product_id` : aucun `Exchange` entre la jointure et l'agrégat. Découper la partition chaude casserait ce partitionnement et obligerait à ajouter un shuffle. Par défaut, AQE renonce à découper une jointure déséquilibrée quand cela ajoute un shuffle. Avec `forceOptimizeSkewedJoin = true` :

```
* HashAggregate (22)
+- ShuffleQueryStage (21)
   +- Exchange (20) hashpartitioning(country, product_id, 200)   ← le shuffle ajouté
      +- * HashAggregate (19)
         +- * SortMergeJoin(skew=true) LeftOuter (17)             ← la partition chaude est découpée
            :- AQEShuffleRead (7) skewed
```

La tâche la plus longue passe de 0,94 s à 0,18 s, mais le shuffle supplémentaire annule le gain (5,8 s contre 5,7 s). AQE avait raison de refuser sur ce cluster.

Les plans du broadcast ([`skew_broadcast.txt`](lot7/explain/skew_broadcast.txt)) et du salage ([`skew_salage.txt`](lot7/explain/skew_salage.txt)) complètent la comparaison : dans le second, on voit le `Generate (11)` qui duplique les versions des clés chaudes avant leur `Exchange`.

## 5. Réplication 3 contre erasure coding

Scripts : [`comparer_erasure_coding.sh`](../scripts/comparer_erasure_coding.sh) (volume, fsck, lecture) et [`tester_panne_datanode_ec.sh`](../scripts/tester_panne_datanode_ec.sh) (pannes). Sorties brutes : [`lot7/ec/`](lot7/ec/). Hadoop 3.3.6, 3 DataNodes.

### Principe

- **Réplication 3** (défaut de HDFS, `dfs.replication = 3`) : chaque bloc est copié en entier sur 3 DataNodes. On peut perdre 2 DataNodes. Coût : 3 octets de disque par octet utile.
- **Erasure coding RS-k-m** (ou XOR-2-1) : le fichier est découpé en cellules de 1 Mio, réparties en bandes sur k blocs de données, et m blocs de parité sont calculés. Les k + m blocs forment un **groupe de blocs**, chacun sur un DataNode différent. On peut perdre m DataNodes. Coût : (k + m) / k.

| Politique | Données + parité | Disque par octet utile | Pannes tolérées | DataNodes nécessaires | Sur notre cluster |
|---|---|---:|---:|---:|---|
| Réplication 3 | 1 bloc, 3 copies | 3,00 | 2 | 3 | oui |
| **XOR-2-1** | 2 + 1 | **1,50** | 1 | 3 | **oui (mesuré)** |
| RS-3-2 | 3 + 2 | 1,67 | 2 | 5 | non : « 5 DataNodes are required » |
| RS-6-3 (la politique de production) | 6 + 3 | 1,50 | 3 | 9 (6 pour écrire) | **refusée à l'écriture** |
| RS-10-4 | 10 + 4 | 1,40 | 4 | 14 | non |

Avec 3 DataNodes, seule XOR-2-1 est utilisable. La copie vers un dossier RS-6-3 échoue ([`rs63_refuse.txt`](lot7/ec/rs63_refuse.txt)) : « could only be written to 3 of the 6 required nodes for RS-6-3-1024k ». HDFS avertit aussi que XOR-2-1 demande 3 racks : nos 3 DataNodes sont dans le même rack, donc la tolérance est garantie face à la perte d'un DataNode, pas d'un rack entier.

### Volume physique (mesuré)

Les mêmes fichiers copiés dans un dossier en réplication 3 et dans un dossier XOR-2-1 (`hdfs dfs -du`, [`volume_physique.txt`](lot7/ec/volume_physique.txt)) :

| Jeu | Taille utile | Réplication 3 | XOR-2-1 | Gain |
|---|---:|---:|---:|---:|
| 16 fichiers Parquet de 26 Mo | 420,0 Mo | 1 259,9 Mo (x3,00) | 631,9 Mo (x1,50) | −50 % |
| 192 fichiers Parquet de 2 Mo | 369,7 Mo | 1 109,2 Mo (x3,00) | 561,7 Mo (x1,52) | −49 % |

Le facteur mesuré est exactement le facteur théorique pour les gros fichiers. Pour les petits, il passe à 1,52 : la dernière bande d'un fichier est incomplète, mais sa parité a la taille de la plus grande cellule. Un fichier de 1,93 Mio donne une cellule de 1 Mio, une de 0,93 Mio et une parité de 1 Mio, soit 2,93 / 1,93 = 1,52. Plus le fichier est petit, pire c'est : un fichier de moins de 1 Mio coûte 2,0 en XOR-2-1 et **4,0 en RS-6-3** (une cellule de données, trois de parité), plus que la réplication. L'erasure coding n'est pas fait pour les petits fichiers, ce qui rejoint le compactage du § 2.

### Ce que montre fsck

Le même fichier de 27,5 Mo, en réplication 3 puis en XOR-2-1 ([`fsck_fichier_rep3.txt`](lot7/ec/fsck_fichier_rep3.txt), [`fsck_fichier_xor.txt`](lot7/ec/fsck_fichier_xor.txt), identifiants raccourcis) :

```
replicated: replication=3, 1 block(s):  OK
0. blk_1073744044 len=27523768 Live_repl=3  [192.168.148.4, 192.168.148.6, 192.168.148.3]

erasure-coded: policy=XOR-2-1-1024k, 1 block(s):  OK
0. blk_-9223372036854769136 len=27523768 Live_repl=3  [blk_-...136: 192.168.148.4,
                                                       blk_-...135: 192.168.148.6,
                                                       blk_-...134: 192.168.148.3]
```

- En réplication, un bloc (identifiant positif) et trois copies identiques de 27,5 Mo.
- En erasure coding, un **groupe** de blocs (identifiant négatif, réservé aux groupes EC) formé de trois blocs internes aux identifiants consécutifs : deux blocs de données d'environ 13,8 Mo et un bloc de parité de même taille, chacun sur un DataNode différent. `Live_repl=3` compte ici les blocs internes vivants, pas des copies.
- Sur les dossiers ([`fsck_rep3_gros.txt`](lot7/ec/fsck_rep3_gros.txt), [`fsck_xor_gros.txt`](lot7/ec/fsck_xor_gros.txt)) : « Total blocks: 16, Average block replication: 3.0 » contre « Total block groups: 16, Average block group size: 3.0 ». 17 fichiers, mais 16 blocs : le fichier `_SUCCESS` de Spark est vide et n'a pas de bloc.

### Tolérance aux pannes (mesurée)

Lecture complète des 16 fichiers et empreinte md5 comparée à celle d'avant la panne ([`panne.txt`](lot7/ec/panne.txt)) :

| Situation | Réplication 3 | XOR-2-1 |
|---|---|---|
| 3 DataNodes | lisible (2 s) | lisible (2 s), même md5 |
| 1 DataNode arrêté | **lisible**, contenu identique (74 s) | **lisible**, contenu identique (37 s) |
| 2 DataNodes arrêtés | **lisible**, contenu identique (80 s) | **illisible** |

C'est la théorie : XOR-2-1 a besoin de 2 blocs internes sur 3 pour reconstituer les données (la cellule manquante est le XOR des deux autres), et il n'en reste qu'un. La réplication 3 lit tant qu'une copie survit. Même résultat sur trois passages du test.

Les durées en mode dégradé ne mesurent pas le coût du calcul de parité. Le NameNode ne déclare un DataNode mort qu'après 10 min 30 s sans signal : pendant le test, il le croit encore vivant (`DataNodes que le NameNode croit vivants : 3`), et le client perd du temps à le contacter pour chaque bloc avant de passer au suivant.

Après la relance des DataNodes, fsck revient à « HEALTHY », sans bloc manquant : les DataNodes sont revenus avec leurs disques, il n'y avait rien à reconstruire. Si un DataNode était perdu pour de bon, le NameNode recréerait ce qui manque au bout de ces 10 min 30 s. En réplication, il copie un bloc depuis un survivant. En erasure coding, il doit relire k blocs internes pour recalculer celui qui manque : k fois plus de trafic réseau, plus le calcul.

> **Correction apportée au lot 8** : ce « HEALTHY » était trompeur. En relançant datanode2 et datanode3 ensemble, ce test leur a fait échanger leurs adresses IP, que Docker attribuait alors dans l'ordre de démarrage. À la relance suivante, le NameNode s'est trompé de nœud et a supprimé 1 557 copies réelles sur datanode2 tout en continuant à les compter. fsck a donc annoncé 3 copies là où il n'en restait que 2. Analyse, correction et prévention (adresses IP fixes dans `docker-compose.yml`) : [`lot8/FICHE_INCIDENT_DATANODE.md`](lot8/FICHE_INCIDENT_DATANODE.md). Les lectures du tableau ci-dessus ne sont pas remises en cause : datanode1 restait en ligne dans les deux cas de panne, et il a gardé toutes ses copies.

### Lecture et écriture

| Lecture par Spark sur YARN (toutes les colonnes, médiane de 3) | Réplication 3 | XOR-2-1 |
|---|---:|---:|
| 16 gros fichiers | 2,89 s | 2,60 s |
| 192 petits fichiers | 3,43 s | 3,05 s |

XOR-2-1 lit un peu plus vite ici : un bloc est lu en parallèle sur 2 DataNodes. Mais tous les DataNodes sont sur le même disque, et ce gain cache un défaut qu'un vrai cluster ferait apparaître. En réplication, une tâche Spark lancée sur le nœud qui porte une copie lit le bloc entier en local (localité des données). En erasure coding, chaque bloc est réparti sur k nœuds : au moins (k − 1)/k des octets traversent le réseau, quelle que soit la tâche.

L'écriture n'est pas concluante sur notre machine : une seule copie par mode, et des durées qui varient du simple au triple d'un passage à l'autre (réplication 3, gros fichiers : 8,1 s puis 3,3 s). En théorie, l'erasure coding écrit 2 fois moins d'octets mais calcule la parité. Ici, ce calcul se fait en Java, la bibliothèque native ISA-L n'est pas installée (`Unable to load native-hadoop library` dans les journaux) ; en production, on l'installe.

### Coût (FinOps)

À volume utile égal, l'erasure coding divise le disque par 2 par rapport à la réplication 3 :

| Pour 100 To utiles | Disque brut | Pannes tolérées | Économie |
|---|---:|---:|---:|
| Réplication 3 | 300 To | 2 | |
| RS-6-3 | 150 To | 3 | 150 To de disque |
| RS-10-4 | 140 To | 4 | 160 To de disque |

L'économie mensuelle vaut `1,5 × volume utile × prix d'un To brut par mois` (disque, serveur, électricité, place en salle) : elle croît avec le volume, alors que les coûts de l'erasure coding sont surtout fixes ou ponctuels :

- un minimum de 9 DataNodes, si possible sur 3 racks, pour RS-6-3 ;
- du CPU à l'écriture et lors des lectures dégradées ;
- du réseau : plus de localité des données, et une reconstruction k fois plus lourde après une panne ;
- des opérations non prises en charge sur les fichiers EC : `hflush` et `hsync` sont sans effet, `append` et `truncate` échouent (documentation HDFS, « Erasure Coding », section Limitations).

Les leviers du lot se cumulent sur le disque. Pour les 20 M de commandes du benchmark :

| Stockage | Taille | Disque consommé |
|---|---:|---:|
| CSV brut, réplication 3 | 1 772,4 Mo | 5 317 Mo |
| Parquet zstd partitionné par mois, réplication 3 | 229,3 Mo | 688 Mo |
| Parquet zstd partitionné par mois, erasure coding 1,5 | 229,3 Mo | 344 Mo |

Soit **15 fois moins de disque** entre la livraison brute et la forme optimisée, dont un facteur 7,7 vient du format et de la compression, et un facteur 2 de l'erasure coding.

### Recommandation par zone

| Zone | Usage | Recommandation |
|---|---|---|
| `/raw`, anciennes partitions de `/bronze` | écrites une fois, relues rarement (rejeu), gros fichiers | erasure coding : RS-6-3 sur un cluster de production |
| `/silver`, `/gold` | relues en permanence par Spark | réplication 3 : la localité des données compte plus que le disque |
| `/landing`, `/checkpoints`, `/spark-logs`, `/tmp` | écrites au fil de l'eau (`hflush`, `append`) ou temporaires | réplication 3 : l'erasure coding ne gère pas ces écritures |
| `/rejects` | petit volume, petits fichiers | réplication 3 : l'erasure coding y coûterait plus de 1,5 |

Sur un cluster de production, la commande serait `hdfs ec -setPolicy -path /raw -policy RS-6-3-1024k`. Elle ne s'applique qu'aux fichiers créés ensuite : les fichiers existants doivent être recopiés.

**Nous ne l'appliquons pas à notre cluster de 3 DataNodes.** La seule politique possible, XOR-2-1, ne tolère qu'une panne au lieu de deux : pour des données brutes qu'on ne peut pas régénérer, nous préférons payer le double de disque. C'est une décision de tolérance aux pannes, chiffrée ci-dessus, pas une impossibilité technique.

## 6. Limites

- **Un seul ordinateur.** Les 3 DataNodes, les 2 NodeManagers et le client partagent le même processeur, la même mémoire et le même disque ; le réseau entre conteneurs est virtuel. Les écarts liés aux entrées-sorties (compression, erasure coding) sont donc sous-estimés, et les écarts liés au CPU surestimés, par rapport à un vrai cluster.
- **2 cœurs d'exécution.** Le skew coûte peu quand il y a peu de cœurs (§ 2). Le nombre de partitions de shuffle (16) est calé sur ce cluster et ce volume : il faudra le remesurer ailleurs, d'où AQE gardé en filet de sécurité.
- **Des durées courtes.** La version optimisée dure 1,9 s, proche des frais fixes d'un job Spark (planification, lancement des tâches). Les derniers leviers (AQE, compression) jouent sur des écarts de quelques dixièmes de seconde, du même ordre que l'écart entre minimum et maximum. Trois exécutions par scénario : assez pour une médiane, pas pour un intervalle de confiance.
- **Le cache du système.** Après la première lecture, les fichiers sont servis depuis la mémoire du système : le coût du CSV mesuré est surtout un coût d'analyse (CPU), pas de disque.
- **Un jeu synthétique.** Il reprend les colonnes du silver et un déséquilibre réglé (30 % sur P00042), mais pas toutes les distributions réelles. Le même benchmark peut être relancé sur le vrai silver (`--source silver --facteur 40`).

## 7. Reproduire

Le benchmark ne dépend d'aucune autre étape du pipeline : il génère son propre jeu. Ne rien lancer d'autre sur le cluster pendant la mesure.

```bash
# Jeu (20 M de commandes, 9 formes), 39 scénarios × 3 exécutions, tableau docs/lot7/benchmark.md : environ 45 min
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot7.sh tout

# Seulement le tableau, à partir de resultats.json (sans Spark, quelques secondes)
docker exec client bash /workspace/scripts/lancer_lot7.sh rapport

# Réplication 3 contre erasure coding (volume, fsck, lecture), environ 3 min, en superutilisateur HDFS
docker exec client bash /workspace/scripts/comparer_erasure_coding.sh

# Tolérance aux pannes, depuis la machine hôte (arrête puis relance des DataNodes), environ 6 min
bash scripts/tester_panne_datanode_ec.sh
```

Contrôles attendus : `[OK] tous les scénarios rendent le même résultat que la version naïve` à la fin du benchmark, `[OK] mesures écrites` à la fin de la comparaison, et dans `docs/lot7/ec/panne.txt` une réplication 3 lisible dans les deux pannes, XOR-2-1 illisible avec deux DataNodes arrêtés.

Régénérer le tableau à partir de `resultats.json` donne un fichier identique au `benchmark.md` versionné (vérifié).

Les tests (`tests/test_performance.py`, 44 tests, dans la CI) vérifient le jeu (reproductible, déséquilibré comme annoncé), l'indicateur (prix à la date de commande, annulées exclues, départage stable), l'égalité des trois stratégies de jointure, le diagnostic et le salage, la relecture identique de chaque forme de stockage, l'élagage des dossiers par mois, la cohérence des scénarios (chaque retrait ne défait qu'un réglage) et le rapport.

## 8. Fichiers

| Fichier | Rôle |
|---|---|
| `src/performance/jeu.py` | jeu de mesure synthétique (ou silver multiplié) |
| `src/performance/stockage.py` | les 9 formes de stockage : écriture et relecture aux mêmes types |
| `src/performance/indicateur.py` | l'indicateur et les trois stratégies de jointure (sort-merge, broadcast, salage) |
| `src/performance/diagnostic.py` | ratio max / médiane par clé et par partition, clés chaudes, facteur de salage |
| `src/performance/scenarios.py` | les 39 scénarios et leurs réglages |
| `src/performance/mesure.py` | durée et métriques des stages (API REST de Spark), plans explain |
| `src/performance/run_performance.py` | point d'entrée : `preparer`, `mesurer`, `lecture` |
| `src/performance/rapport.py` | `benchmark.md` à partir de `resultats.json`, sans Spark |
| `scripts/lancer_lot7.sh` | lanceur YARN du benchmark |
| `scripts/comparer_erasure_coding.sh` | réplication 3 contre EC : volume, fsck, lecture |
| `scripts/tester_panne_datanode_ec.sh` | arrêt de 1 puis 2 DataNodes, relecture |
| `docs/lot7/resultats.json` | toutes les mesures brutes (chaque exécution) |
| `docs/lot7/benchmark.md` | le tableau de benchmark |
| `docs/lot7/explain/` | plans d'exécution |
| `docs/lot7/ec/` | sorties fsck, volume physique, test de panne |
| `docs/lot7/3_coeurs/` | contre-essai du skew avec 3 exécuteurs |

## Correspondance avec la grille d'évaluation

| Attendu de la grille | Où |
|---|---|
| Version naïve et version optimisée mesurées sur un même indicateur, au moins trois leviers | § 1, § 3 : six leviers, 39 scénarios, résultat identique vérifié |
| Leviers classés par impact, limites et coûts discutés, résultats reproductibles | En bref, § 6, § 7 |
| Trois explain commentés | § 4 |
| Skew diagnostiqué (ratio max sur médiane) et corrigé, deux méthodes comparées | § 2, skew |
| Cache justifié | § 2, cache |
| Nombre de partitions justifié par des mesures | § 2, partitions de shuffle |
| Exécution sur YARN | § 1, protocole |
| Erasure coding comparé à la réplication avec chiffres, sortie fsck analysée | § 5 |
| Coût et impact des choix (FinOps, C21) ; sélection argumentée des formats (C5) | § 5, § 2 format et compression |
