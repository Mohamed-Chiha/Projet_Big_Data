# Tableau de benchmark du lot 7

Généré par `python3 -m src.performance.rapport` à partir de `resultats.json` (médiane de plusieurs exécutions, voir la colonne « min à max »).

Les variations de durée se lisent « −45 % (x1,8) » : 45 % plus court, 1,8 fois plus rapide ; « + » : plus lent.

## Diagnostic du skew

4 687 080 lignes entrent dans la jointure, 600 produits. Produit le plus fréquent : P00042, 30.2 % des lignes ; médiane par produit : 3 876 lignes. Clés chaudes (plus de 10 x la médiane) : P00001, P00002, P00003, P00042. Durée du diagnostic : 16,9 s.

| Partitions de shuffle | Ratio max/médiane par clé | Lignes, partition médiane | Lignes, plus grosse partition | Ratio max/médiane par partition | Facteur de salage | Plus grosse partition après salage | Ratio après salage |
|---|---:|---:|---:|---:|---:|---:|---:|
| 200 | 365 | 14 402 | 1 432 981 | 99,5 | 64 | 102 876 | 5,3 |
| 16 | 365 | 197 176 | 1 577 059 | 8,0 | 8 | 595 416 | 2,5 |

## Chaque levier contre sa référence

| Levier | Scénario | Description | Médiane (s) | Min à max (s) | Durée contre la référence du levier | Lu (Mo) | Stocké (Mo) | Shuffle écrit (Mo) | Tâche max / médiane (s) | Même résultat |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| Format | `format_parquet` | Parquet snappy | 4,3 | 4,0 à 6,9 | - | 115,8 | - | 68,6 | 0,82 / 0,01 | oui |
| Skew | `skew_broadcast` | Méthode 1 : broadcast de la table de versions | 3,4 | 3,2 à 4,9 | −20 % (x1,2) | 115,8 | - | 1,3 | 0,91 / 0,88 | oui |
| Skew | `skew_salage` | Méthode 2 : salage de la clé chaude | 5,8 | 4,7 à 5,9 | +36 % (x0,7) | 115,8 | - | 73,4 | 0,12 / 0,02 | oui |
| Skew | `skew_aqe_force` | Méthode 3 bis : AQE forcé à découper (forceOptimizeSkewedJoin) | 5,6 | 5,5 à 6,6 | +31 % (x0,8) | 115,8 | - | 69,3 | 0,30 / 0,01 | oui |
