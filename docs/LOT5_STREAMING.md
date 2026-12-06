# Lot 5 · Streaming capteurs

Code : `src/streaming/capteurs.py` (transformations) et `src/streaming/run_streaming.py` (requêtes).
Tests : `tests/test_streaming.py`. Contrôle sur le cluster : `scripts/verifier_streaming.py`.

## Ce que fait le flux

`stream_replay.py` dépose un fichier JSON Lines toutes les 5 s dans `/landing/capteurs`. Spark Structured
Streaming lit ce dossier (source fichiers, Kafka est hors périmètre) et fait tourner trois requêtes, chacune
avec son checkpoint dans `/checkpoints/capteurs/<requête>` :

| Requête | Sortie | Contenu |
|---|---|---|
| `rejets` | `/rejects/capteurs` | lignes écartées, telles que reçues, avec leur motif |
| `evenements` | `/silver/capteurs` | événements valides, sans doublon, avec l'heure d'arrivée et le retard |
| | `/gold/capteurs_alertes` | mesures au-dessus du seuil (température > 85 °C, vibration > 12 mm/s, pression > 8 bar) |
| `fenetres` | `/gold/capteurs_fenetres` | par minute, machine et métrique : nombre de mesures, moyenne, min, max, dépassements |

## Anomalies trouvées dans J1

Sur les 120 fichiers de l'échantillon (10 783 lignes) :

| Anomalie | Nombre | Traitement |
|---|---:|---|
| ligne JSON coupée | 27 | rejet `ligne_malformee` |
| valeur nulle | 52 | rejet `valeur_absente` |
| valeur à -999 (capteur en défaut) | 7 | rejet `valeur_absente` |
| valeur envoyée en texte (`"58.14"`) | 22 | gardée : `value` est lu en texte puis converti |
| même `event_id` reçu deux fois | 201 | dédoublonné, parfois à 15 s d'écart, dans deux fichiers |
| retard entre `event_time` et l'arrivée du fichier | max 299,6 s | couvert par le watermark |

Le retard se lit dans le nom du fichier (`capteurs_20260131T080005.jsonl` = heure d'arrivée), il est gardé dans
la colonne `retard_s` du silver.

## Choix

**Watermark de 6 minutes.** Le retard maximal mesuré est de 300 s ; on ajoute une minute de marge. Plus court,
on perdrait des mesures ; plus long, l'état garde plus de clés en mémoire et les fenêtres sortent plus tard.
Spark écarte un événement en retard par rapport au watermark du micro-lot précédent, pas du lot en cours
(vu en test : il faut un lot de plus pour que l'événement soit ignoré). En pratique la tolérance est donc
un peu plus large que 6 minutes, jamais plus courte.

**Dédoublonnage sur `(event_id, event_time)`.** Avec `event_time` dans la clé, Spark sait purger l'état une
fois le watermark dépassé. Sans lui, l'état grossirait sans fin.

**Fenêtres d'une minute, mode append.** Une fenêtre n'est écrite qu'une fois, quand le watermark l'a fermée :
les résultats écrits sont définitifs. La contrepartie : les 6 dernières minutes du flux ne sont pas encore
écrites quand le flux s'arrête. La moyenne est calculée en décimal : en `double`, l'arrondi changeait d'un
rejeu à l'autre selon l'ordre des additions (12 fenêtres sur 540 différaient du calcul batch).

**Écriture idempotente.** Chaque requête écrit avec `foreachBatch` dans une partition `batch_id=<n>`, en
overwrite dynamique. Si le job tombe après avoir écrit et avant de valider le micro-lot dans le checkpoint,
Spark rejoue le même `batch_id` au redémarrage : la partition est remplacée, rien n'est ajouté.

**Trois requêtes plutôt qu'une.** Les rejets sortent avant le dédoublonnage, les fenêtres ont besoin d'une
agrégation avec état : ce sont des plans différents. Chaque requête relit les fichiers, ce qui reste léger
(2,6 Mo pour J1).

## Lancer

```bash
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/reinitialiser_streaming.sh
# terminal 1 : le flux (Ctrl+C pour l'arrêter)
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/lancer_streaming.sh
# terminal 2 : les capteurs, un fichier toutes les 5 s (--speed 10 pour accélérer)
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/rejouer_capteurs.sh J1
# ensuite
docker exec -e HADOOP_USER_NAME=etl client bash /workspace/scripts/verifier_streaming.sh
```

`lancer_streaming.sh --une-fois` traite les fichiers déjà déposés puis s'arrête (trigger `availableNow`).

## Résultats sur J1 (cluster YARN)

```
[INFO] 10783 lignes déposées = 10496 uniques + 86 rejets + 201 doublons
[OK] rejets : même nombre qu'en batch : 86
[OK] silver : event_id uniques : 10496
[OK] silver : aucun événement tardif ignoré : 0
[OK] total = propres + rejets + doublons + tardifs : 10783
[OK] alertes : même nombre qu'en batch : 60
[OK] fenêtres : une seule ligne par fenêtre, machine et métrique : 540
[OK] fenêtres : identiques au calcul batch : 0
```

60 alertes : 20 par métrique, surtout sur IT-TOR-01-M06 (15) et DE-HAM-01-M08 (12).

## Reprise après arrêt

`scripts/prouver_reprise_streaming.sh` rejoue le scénario complet :

```
== 1. Fichiers 1 à 60, premier lancement
[OK] evenements : 11 micro-lots, 5334 lignes lues, 0 tardives ignorées
== 2. Panne simulée : dernier commit effacé
   evenements : micro-lot 9 écrit mais non validé
== 3. Redémarrage sans nouveau fichier : le micro-lot non validé est rejoué
[OK] evenements : 2 micro-lots, 548 lignes lues, 0 tardives ignorées
   fichiers Parquet du silver : 160 avant, 160 après le rejeu (remplacés, pas ajoutés)
== 4. Fichiers 61 à 120, le flux reprend
[OK] evenements : 11 micro-lots, 5449 lignes lues, 0 tardives ignorées
== 5. Vérification
Tous les contrôles sont OK.
```

Testé aussi à la main en mode continu : `kill -9` du job au milieu du flux, puis relance. Le second lancement
ne lit que les 5 449 lignes arrivées après l'arrêt, et la vérification reste entièrement OK.

## Point d'exploitation

Le quota de `/checkpoints` est passé de 1 Go à 10 Go. Les checkpoints ne pèsent que 552 Ko sur J1, mais HDFS
réserve un bloc complet (128 Mo × 3 copies) pour chaque fichier en cours d'écriture, et l'état écrit plusieurs
fichiers en même temps : le job s'arrêtait sur `DSQuotaExceededException` (1,13 Go réservés).
