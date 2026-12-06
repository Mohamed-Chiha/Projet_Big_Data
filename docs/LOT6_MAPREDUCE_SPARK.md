# Lot 6 · MapReduce contre Spark

Calcul : chiffre d'affaires par pays, avec un compteur par type de ligne invalide.

| Version | Fichiers |
|---|---|
| Hadoop Streaming | `src/mapreduce/mapper.py`, `src/mapreduce/reducer.py` (aussi utilisé comme combiner) |
| Spark | `src/mapreduce/ca_pays_spark.py` |
| Lancement et mesures | `scripts/lancer_lot6.sh`, jeu agrandi : `scripts/agrandir_jeu_lot6.sh` |
| Test | `tests/test_mapreduce.py` : les deux versions donnent le même résultat sur 15 lignes piégées |

## Même calcul des deux côtés

- Règles de validité du silver (`src/silver/commandes.py`), dans le même ordre ; une ligne invalide est comptée
  sous son premier motif.
- CA = quantité × prix facturé, hors commandes annulées ; pays normalisé (`fr`, `France`, `FRA` → `FR`),
  déduit de l'entrepôt s'il manque.
- Pas de dédoublonnage par `order_id` : en MapReduce il faudrait un second job (regrouper par commande, puis
  par pays). Les totaux sont donc un peu au-dessus du gold (32 642 071,75 € pour la France contre
  32 261 777,28 € dans `kpi_ca_jour_pays`).
- Côté MapReduce, les compteurs passent par `reporter:counter:GlobalTech,<nom>,<n>` sur stderr. Côté Spark,
  un seul `groupBy(motif, pays, annulée)` donne en un passage le CA et les compteurs.

Les résultats sont identiques au centime, pays par pays, et les compteurs aussi :

```
lignes_lues 101200 · valides 99359 · annulées 5032
rejets : order_ts_hors_periode 508 · quantite_invalide 413 · client_manquant 330 · prix_invalide 255
         product_id_invalide 216 · order_ts_invalide 63 · ligne_malformee 56
[OK] CA par pays identique à MapReduce
```

## Mesures

Cluster du projet (2 NodeManagers, 2 exécuteurs Spark de 768 Mo), Docker Desktop avec 4 CPU et 6 Go.
Durée = de la soumission à la fin du job, démarrage des conteneurs YARN compris.

**Échantillon J1 : 101 200 lignes, 8,8 Mo, 3 fichiers** (3 lancements)

| | MapReduce | Spark, CSV brut | Spark, Parquet bronze |
|---|---:|---:|---:|
| Durée totale | 15 à 17 s | 18 à 24 s | 17 à 18 s |
| Enregistrements lus | 101 203 | 101 201 | 101 200 |
| Octets lus | 8,75 Mo | 8,82 Mo | 2,16 Mo |

**J1 copié 40 fois : 4 048 000 lignes, 334 Mo, 120 fichiers** (volume d'une vraie livraison)

| | MapReduce | Spark, CSV brut | Spark, Parquet bronze |
|---|---:|---:|---:|
| Durée totale | 145,8 s | 27,1 s | 24,1 s |
| Enregistrements lus | 4 048 120 | 4 048 001 | 4 048 000 |
| Octets lus | 350 Mo | 350 Mo | 73 Mo |
| Tâches de lecture | 120 maps | regroupées en partitions | regroupées en partitions |

Les enregistrements lus en trop sont les en-têtes (un par fichier pour MapReduce, une lecture d'en-tête pour
Spark).

Côté MapReduce sur 4 M de lignes : 278 s de temps cumulé en map, 106 s en reduce, 74 s de CPU. Le combiner
fait passer 3 773 080 sorties de map à 1 200 lignes avant le shuffle (19,5 Ko échangés).

## Ce qu'on en retient

- **Sur un petit volume, MapReduce n'est pas plus lent.** Sur 8 Mo, le temps est surtout celui du démarrage
  des conteneurs YARN, et Spark en démarre plus (driver, Application Master, exécuteurs).
- **Sur le volume d'une livraison, Spark est 5 à 6 fois plus rapide.** MapReduce lance une tâche map par
  fichier (120 JVM et 120 processus Python pour des fichiers de 2,8 Mo), alors que Spark regroupe les petits
  fichiers dans des partitions de 128 Mo au plus. Le mapper Python ajoute aussi le coût du passage par
  stdin/stdout à chaque ligne.
- **Le Parquet du bronze lit 5 fois moins d'octets** (73 Mo contre 350 Mo) : format colonne compressé, seules
  les colonnes utiles sont lues. Le gain en temps est faible ici parce que le calcul domine sur ce volume.
- **Code.** Le mapper fait 149 lignes : il réécrit en Python les règles du silver (formats de date, pays,
  montants) et toute modification devra être faite deux fois. La version Spark réutilise `normaliser` et
  `regles` du silver : le calcul tient en une dizaine de lignes. Le dédoublonnage coûterait un job de plus
  en MapReduce, une ligne en Spark.
- **Ce que MapReduce garde pour lui** : pas de mémoire à régler côté exécuteurs, chaque tâche relancée seule
  en cas de panne, et des compteurs intégrés visibles dans l'interface YARN.

## Relancer

```bash
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot6.sh J1
# volume d'une livraison (40 copies de l'échantillon, rangées dans /tmp/bench, le vrai /raw n'est pas touché)
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/agrandir_jeu_lot6.sh 40
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_lot6.sh J1 /tmp/bench
```

Le combiner reprend le reducer : une somme peut se faire en plusieurs fois sans changer le résultat.
