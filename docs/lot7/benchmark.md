# Tableau de benchmark du lot 7

Généré par `python3 -m src.performance.rapport` à partir de `resultats.json` (médiane de plusieurs exécutions, voir la colonne « min à max »).

Les variations de durée se lisent « −45 % (x1,8) » : 45 % plus court, 1,8 fois plus rapide ; « + » : plus lent.

## Jeu de mesure

Jeu synthetique : 20 000 000 commandes sur 12 mois, produit chaud P00042 (30 % des commandes avant la queue), graine 7. Cluster : 2 exécuteurs de 1 cœur et 768m. Mesuré le 2026-12-06 18:08.

| Disposition | Contenu | Taille (Mo) | Fichiers | Écriture (s) |
|---|---|---:|---:|---:|
| csv | CSV brut, en-tête, en parts comme une livraison | 1 772,4 | 601 | 84,1 |
| parquet_snappy | Parquet, compression snappy (défaut de Spark) | 420,0 | 17 | 35,9 |
| parquet_none | Parquet, sans compression | 689,3 | 17 | 28,4 |
| parquet_gzip | Parquet, compression gzip | 326,7 | 17 | 37,6 |
| parquet_zstd | Parquet, compression zstd | 282,1 | 17 | 28,4 |
| orc_snappy | ORC, compression snappy | 369,1 | 17 | 33,6 |
| parquet_mois_naif | Parquet partitionné par mois, écrit sans regrouper (beaucoup de petits fichiers) | 369,7 | 192 | 43,3 |
| parquet_mois_compact | Parquet partitionné par mois, un fichier par mois | 278,3 | 12 | 40,0 |
| parquet_mois_compact_zstd | Parquet partitionné par mois, un fichier par mois, zstd | 229,3 | 12 | 44,3 |

## Diagnostic du skew

4 687 080 lignes entrent dans la jointure, 600 produits. Produit le plus fréquent : P00042, 30.2 % des lignes ; médiane par produit : 3 876 lignes. Clés chaudes (plus de 10 x la médiane) : P00001, P00002, P00003, P00042. Durée du diagnostic : 14,5 s.

| Partitions de shuffle | Ratio max/médiane par clé | Lignes, partition médiane | Lignes, plus grosse partition | Ratio max/médiane par partition | Facteur de salage | Plus grosse partition après salage | Ratio après salage |
|---|---:|---:|---:|---:|---:|---:|---:|
| 200 | 365 | 14 402 | 1 432 981 | 99,5 | 64 | 102 876 | 5,3 |
| 16 | 365 | 197 176 | 1 577 059 | 8,0 | 8 | 595 416 | 2,5 |

## Chaque levier contre sa référence

| Levier | Scénario | Description | Médiane (s) | Min à max (s) | Durée contre la référence du levier | Lu (Mo) | Stocké (Mo) | Shuffle écrit (Mo) | Tâche max / médiane (s) | Même résultat |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| Référence | `naif` | CSV, types devinés, jointure sort-merge, 200 partitions, sans cache | 33,1 | 32,3 à 39,6 | - | 3 544,9 | 1 772,4 | 69,5 | 1,03 / 0,94 | oui |
| Format | `format_csv_schema` | CSV avec schéma explicite (pas de lecture pour deviner les types) | 15,9 | 15,5 à 17,0 | −52 % (x2,1) | 1 772,4 | 1 772,4 | 69,5 | 0,86 / 0,70 | oui |
| Format | `format_parquet` | Parquet snappy | 5,7 | 5,5 à 7,5 | −83 % (x5,9) | 115,8 | 420,0 | 68,6 | 0,94 / 0,01 | oui |
| Format | `format_orc` | ORC snappy | 5,6 | 5,6 à 6,9 | −83 % (x5,9) | 161,6 | 369,1 | 68,6 | 1,01 / 1,00 | oui |
| Compression | `compression_none` | Parquet sans compression | 5,5 | 5,1 à 8,5 | −3 % (x1,0) | 116,5 | 689,3 | 68,7 | 1,01 / 0,01 | oui |
| Compression | `compression_gzip` | Parquet gzip | 6,0 | 6,0 à 6,5 | +7 % (x0,9) | 106,7 | 326,7 | 68,6 | 0,92 / 0,01 | oui |
| Compression | `compression_zstd` | Parquet zstd | 6,1 | 4,4 à 6,2 | +7 % (x0,9) | 106,1 | 282,1 | 68,6 | 1,19 / 0,01 | oui |
| Partitionnement du stockage | `stockage_mois_naif` | Parquet partitionné par mois, petits fichiers | 4,3 | 4,3 à 5,1 | −23 % (x1,3) | 25,6 | 369,7 | 67,7 | 0,88 / 0,01 | oui |
| Partitionnement du stockage | `stockage_mois_compact` | Parquet partitionné par mois, un fichier par mois | 4,4 | 4,2 à 5,0 | −22 % (x1,3) | 23,8 | 278,3 | 67,6 | 0,77 / 0,01 | oui |
| Skew | `skew_broadcast` | Méthode 1 : broadcast de la table de versions | 3,8 | 3,5 à 4,2 | −32 % (x1,5) | 115,8 | 420,0 | 1,3 | 0,94 / 0,86 | oui |
| Skew | `skew_salage` | Méthode 2 : salage de la clé chaude | 6,5 | 5,6 à 6,5 | +14 % (x0,9) | 115,8 | 420,0 | 73,4 | 0,07 / 0,01 | oui |
| Skew | `skew_aqe` | Méthode 3 : AQE, réglages par défaut (ne s'applique pas ici, voir le plan) | 5,1 | 4,3 à 5,1 | −9 % (x1,1) | 115,8 | 420,0 | 68,6 | 0,70 / 0,01 | oui |
| Skew | `skew_aqe_force` | Méthode 3 bis : AQE forcé à découper (forceOptimizeSkewedJoin) | 5,8 | 5,5 à 6,2 | +2 % (x1,0) | 115,8 | 420,0 | 69,3 | 0,18 / 0,01 | oui |

## Ce que chaque levier apporte à la version optimisée

Version optimisée : 1,9 s (1,7 à 2,0). La colonne de variation se lit « ce que le levier fait gagner à la version optimisée ».

| Rang | Levier retiré | Scénario | Description | Médiane (s) | Min à max (s) | Durée de l'optimisée contre cette version | Lu (Mo) | Même résultat |
|---:|---|---|---|---:|---:|---:|---:|---|
| 1 | Format | `retrait_format` | optimisée, mais en CSV (schéma explicite) | 13,1 | 13,0 à 13,5 | −86 % (x7,1) | 1 772,4 | oui |
| 2 | Skew | `retrait_broadcast` | optimisée, mais jointure sort-merge (skew non corrigé) | 3,0 | 2,9 à 3,1 | −38 % (x1,6) | 21,6 | oui |
| 3 | Partitionnement du stockage | `retrait_partitionnement` | optimisée, mais sans partitionnement par mois | 2,6 | 2,3 à 2,6 | −28 % (x1,4) | 106,1 | oui |
| 4 | AQE | `retrait_aqe` | optimisée, mais sans AQE | 1,8 | 1,8 à 1,9 | +3 % (x1,0) | 21,6 | oui |
| 5 | Partitions de shuffle | `retrait_shuffle` | optimisée, mais 200 partitions de shuffle | 1,8 | 1,8 à 1,9 | +3 % (x1,0) | 21,6 | oui |
| 6 | Compression | `retrait_compression` | optimisée, mais compression snappy | 1,7 | 1,6 à 1,8 | +10 % (x0,9) | 23,8 | oui |

## Parcours cumulé, de la version naïve à la version optimisée

| Étape | Scénario | Médiane (s) | Min à max (s) | Durée contre l'étape précédente | Durée contre la version naïve | Lu (Mo) | Stocké (Mo) | Même résultat |
|---|---|---:|---:|---:|---:|---:|---:|---|
| Version naïve | `naif` | 33,1 | 32,3 à 39,6 | - | - | 3 544,9 | 1 772,4 | oui |
| + format Parquet | `format_parquet` | 5,7 | 5,5 à 7,5 | −83 % (x5,9) | −83 % (x5,9) | 115,8 | 420,0 | oui |
| + partitionnement par mois | `stockage_mois_compact` | 4,4 | 4,2 à 5,0 | −22 % (x1,3) | −87 % (x7,5) | 23,8 | 278,3 | oui |
| + broadcast (skew) | `cumul_broadcast` | 3,6 | 3,3 à 4,7 | −18 % (x1,2) | −89 % (x9,1) | 23,8 | 278,3 | oui |
| + 16 partitions de shuffle | `cumul_shuffle` | 1,8 | 1,8 à 1,9 | −50 % (x2,0) | −94 % (x18,2) | 23,8 | 278,3 | oui |
| + compression zstd | `cumul_compression` | 1,9 | 1,9 à 2,3 | +2 % (x1,0) | −94 % (x17,8) | 21,6 | 229,3 | oui |
| Version optimisée (+ AQE) | `optimise` | 1,9 | 1,7 à 2,0 | −1 % (x1,0) | −94 % (x17,9) | 21,6 | 229,3 | oui |

## Partitions de shuffle

| Réglage | Médiane (s) | Min à max (s) | Tâches | Shuffle écrit (Mo) | Tâche max / médiane (s) |
|---|---:|---:|---:|---:|---:|
| 2 partitions de shuffle | 4,0 | 3,9 à 4,1 | 14 | 79,8 | - |
| 4 partitions de shuffle | 3,7 | 3,6 à 3,8 | 22 | 78,6 | 1,55 / 0,77 |
| 8 partitions de shuffle | 3,4 | 2,9 à 3,4 | 38 | 77,4 | 1,14 / 0,32 |
| 16 partitions de shuffle | 3,0 | 2,9 à 3,1 | 70 | 75,9 | 0,82 / 0,12 |
| 32 partitions de shuffle | 3,4 | 3,2 à 3,7 | 134 | 74,0 | 0,78 / 0,06 |
| 64 partitions de shuffle | 3,9 | 3,7 à 4,0 | 248 | 71,7 | 0,75 / 0,03 |
| 200 partitions de shuffle | 4,8 | 4,1 à 5,1 | 656 | 68,6 | 0,83 / 0,01 |
| AQE regroupe seul les 200 partitions **← plus rapide** | 3,0 | 2,7 à 3,1 | 12 | 68,2 | - |

## Cache

| Scénario | Médiane (s) | Min à max (s) | Lignes lues | Lu (Mo) | Débord disque (Mo) | Durée avec cache contre sans cache | Même résultat |
|---|---:|---:|---:|---:|---:|---:|---|
| base bon marché, 3 calculs, sans cache | 5,1 | 5,1 à 5,1 | 60 002 598 | 328,2 | 0,0 | - | oui |
| base bon marché, 3 calculs, avec cache | 9,3 | 9,2 à 10,2 | 20 001 810 | 426,0 | 0,0 | +84 % (x0,5) | oui |
| base bon marché, 1 seul calcul, sans cache | 2,1 | 2,0 à 2,3 | 20 000 866 | 115,8 | 0,0 | - | oui |
| base bon marché, 1 seul calcul, avec cache (inutile) | 7,7 | 7,6 à 8,3 | 20 000 866 | 210,1 | 0,0 | +269 % (x0,3) | oui |
| base coûteuse, 3 calculs, sans cache | 36,4 | 36,4 à 38,4 | 14 063 838 | 5 317,3 | 0,0 | - | oui |
| base coûteuse, 3 calculs, avec cache | 20,7 | 20,2 à 21,3 | 4 688 944 | 2 012,7 | 0,0 | −43 % (x1,8) | oui |
| base coûteuse, 1 seul calcul, sans cache | 13,3 | 12,5 à 14,7 | 4 687 946 | 1 772,4 | 0,0 | - | oui |
| base coûteuse, 1 seul calcul, avec cache (inutile) | 18,8 | 18,6 à 19,4 | 4 687 946 | 1 772,4 | 0,0 | +41 % (x0,7) | oui |

## Lecture selon le mode de stockage HDFS

| Stockage | Dossier | Médiane (s) | Min à max (s) | Lu (Mo) | Tâches |
|---|---|---:|---:|---:|---:|
| rep3_gros | /tmp/bench7_ec/rep3_gros | 2,89 | 2,8 à 4,2 | 419,7 | 4 |
| xor_gros | /tmp/bench7_ec/xor_gros | 2,60 | 2,5 à 3,2 | 420,0 | 4 |
| rep3_petits | /tmp/bench7_ec/rep3_petits | 3,43 | 3,1 à 3,9 | 369,4 | 9 |
| xor_petits | /tmp/bench7_ec/xor_petits | 3,05 | 2,9 à 3,6 | 370,1 | 9 |
