# Fiche d'incident · Données illisibles après la panne d'un seul DataNode

| | |
|---|---|
| Date | 6 décembre 2026, détecté à 21:05, corrigé à 21:38 (heure de Paris ; les journaux Hadoop sont en UTC, une heure de moins) |
| Système | cluster Docker du projet : 1 NameNode, 3 DataNodes, réplication 3 (Hadoop 3.3.6) |
| Détecté par | la simulation de panne du lot 8 ([`scripts/simuler_panne_datanode.sh`](../../scripts/simuler_panne_datanode.sh)), troisième essai |
| Gravité | haute : la réplication 3 doit supporter la perte de 2 DataNodes, elle n'a pas supporté la perte d'un seul |
| Données touchées | données de test (`/tmp/lot8_panne`, `/tmp/bench7*`, journaux Spark et YARN). Les zones du pipeline (`/raw` à `/gold`) étaient vides sur ce cluster. Aucune perte définitive |
| Preuves | [`incident/`](incident/) ; sortie de l'essai qui a révélé l'incident : [`incident/simulation/journal.txt`](incident/simulation/journal.txt) |

**En une phrase** : deux relances de DataNodes par le test du lot 7 ont échangé leurs adresses IP. Le NameNode s'est trompé de nœud, a supprimé 1 557 copies réelles sur datanode2 tout en continuant à les compter. Pendant une heure, `fsck` a affiché « HEALTHY, 3 copies » alors que les données n'en avaient que 2, et la panne de datanode3 a rendu des blocs illisibles.

## 1. Symptôme

Pendant la simulation de 21:04, `docker kill datanode3` : un DataNode sur trois arrêté.

| Contrôle | Attendu (réplication 3, 1 nœud en panne) | Observé |
|---|---|---|
| `fsck` juste avant la panne | sain | `HEALTHY`, 3,0 copies par bloc en moyenne, 0 bloc sous-répliqué |
| Lecture du fichier de 300 Mo, 3 fois | contenu identique, éventuellement lent | **flux vide** (md5 `d41d8cd9…`, celui de 0 octet), 29 à 46 s, 27 avertissements par lecture |
| Job Spark sur YARN (6 M lignes) | même empreinte | **échec** |
| Écriture d'un fichier de 64 Mo | 2 copies (les 2 nœuds vivants) | **1 seule copie** |

Les avertissements du client HDFS ([`incident/client_lecture_pendant_panne.txt`](incident/client_lecture_pendant_panne.txt)) :

```
WARN hdfs.DFSClient: Failed to connect to /192.168.148.3:9866 ... ReplicaNotFoundException: Replica not found for ...blk_1073744259_4059
WARN hdfs.DFSClient: Failed to connect to /192.168.148.6:9866 ... java.net.NoRouteToHostException: No route to host
WARN hdfs.DFSClient: No live nodes contain block ...blk_1073744259_4059
```

`192.168.148.6` est datanode3, en panne : l'échec est normal. `192.168.148.3` est datanode2, **vivant** : il répond qu'il n'a pas la copie que le NameNode lui attribue. Signe avant-coureur, la lecture de référence, avant la panne, avait déjà reçu ce refus de datanode2 ; elle avait abouti grâce à la troisième copie.

## 2. Hypothèses

| # | Hypothèse | Ce qu'elle prédit | Verdict |
|---|---|---|---|
| H1 | Le NameNode ne sait pas encore que datanode3 est tombé (déclaration de mort après 630 s) et envoie le client vers lui | lectures **lentes** (attente de 60 s par tentative, mesurée au premier essai) mais **réussies** grâce aux deux autres copies | rejetée : les lectures échouent, « No live nodes contain block » |
| H2 | Copies abîmées sur disque | erreurs de somme de contrôle, blocs `Corrupt` dans fsck | rejetée : aucune erreur de somme de contrôle, `Corrupt blocks: 0` ; l'erreur est *ReplicaNotFound* (copie absente, pas abîmée) |
| H3 | datanode2 n'a pas des copies que le NameNode croit chez lui | refus de datanode2, moins de blocs sur datanode2 que sur les autres | **confirmée** (preuves 1 à 3) |
| H4 | fsck se fie à une carte des blocs fausse | des blocs dont la liste de copies cite deux fois le même DataNode | **confirmée** (preuve 4) |
| H5 | L'identité réseau des DataNodes a changé | changement d'IP dans l'historique des inscriptions au NameNode | **confirmée** (preuves 5 et 6) : c'est la cause |

## 3. Preuves

| # | Constat | Fichier |
|---|---|---|
| 1 | Le NameNode compte **213 blocs sur datanode2**, contre 1 788 sur datanode1 et 1 780 sur datanode3. Avec 3 DataNodes et une réplication 3, chacun devrait porter une copie de chaque bloc | [`blocs_par_datanode_avant_correction.txt`](incident/blocs_par_datanode_avant_correction.txt) |
| 2 | Sur le disque de datanode2 : 208 blocs d'erasure coding et **8 blocs répliqués**, contre 1 584 sur datanode1 et 1 572 sur datanode3 | [`blocs_sur_disque_sans_dn3.txt`](incident/blocs_sur_disque_sans_dn3.txt) |
| 3 | datanode2 refuse les lectures : `ReplicaNotFoundException`, y compris pendant l'essai précédent | [`datanode2_replica_absente.txt`](incident/datanode2_replica_absente.txt) |
| 4 | 15 blocs dont la liste de copies, dans fsck, cite **deux fois datanode2** (`192.168.148.3`) : fsck les compte comme 3 copies | [`fsck_copies_en_double.txt`](incident/fsck_copies_en_double.txt) |
| 5 | Inscriptions au NameNode : à 19:59:35, **datanode2 et datanode3 ont échangé leurs IP** (`.6` → `.3` et `.3` → `.6`). Le NameNode écrit `Removing a node` et `192.168.148.6:9866 is replaced by …` | [`namenode_inscriptions.txt`](incident/namenode_inscriptions.txt), [`namenode_journal_18h59_19h12.txt`](incident/namenode_journal_18h59_19h12.txt) |
| 6 | À 20:12:17, nouvelle relance des deux DataNodes : le stockage de datanode2 (`DS-8b08…`) est **rattaché une seconde fois**. Deux secondes plus tard, le NameNode écrit `Rescan of postponedMisreplicatedBlocks completed … 1557 blocks were removed`, et datanode2 programme **1 557 suppressions** dans la même minute (datanode1 : 0) | [`namenode_journal_18h59_19h12.txt`](incident/namenode_journal_18h59_19h12.txt), [`suppressions_par_minute.txt`](incident/suppressions_par_minute.txt) |
| 7 | Redémarré, le NameNode reconstruit sa carte à partir des seuls rapports réels de datanode1 et datanode2 : `Status: CORRUPT`, **5 blocs sans aucune copie vivante** (143 Mo, uniquement sur datanode3), 1 580 blocs sous-répliqués, **1,0 copie par bloc en moyenne** | [`fsck_apres_redemarrage_namenode_sans_dn3.txt`](incident/fsck_apres_redemarrage_namenode_sans_dn3.txt) |

## 4. Cause

### Chronologie (heure de Paris)

| Heure | Événement |
|---|---|
| 18:40 | démarrage du cluster ; Docker attribue les IP dans l'ordre de démarrage : datanode1 `.4`, datanode3 `.3`, datanode2 `.6` |
| 19:59:35 | le test de panne double du lot 7 ([`tester_panne_datanode_ec.sh`](../../scripts/tester_panne_datanode_ec.sh)) arrête datanode3 puis datanode2, puis relance datanode1, datanode2, datanode3 dans cet ordre. Docker redistribue les IP libérées : **datanode2 prend `.3`, datanode3 prend `.6`** |
| 20:12:17 | nouvelle relance des deux DataNodes par le même test (son fsck de `/tmp/bench7_ec` tombe dans la même seconde). Le NameNode voit 4 copies pour 1 557 blocs, en supprime une par bloc (sur datanode2) et garde l'entrée fantôme |
| 20:12 à 21:15 | **exposition** : les données répliquées ont 2 copies réelles (datanode1 et datanode3) ; fsck en annonce 3 |
| 20:46 | premier essai de la simulation : réussi. Ses données venaient d'être écrites, et leurs copies existaient encore toutes sur les disques |
| 20:57 | relance de datanode3 à la fin de cet essai, suivie de 15 suppressions sur datanode1 et datanode2, autant que de blocs qui citent deux fois datanode2 (preuve 4). Il est probable que la carte fausse ait encore supprimé des copies réelles à cette réinscription ; ce n'est pas vérifié bloc par bloc |
| 21:04 | troisième essai : un bloc du fichier de test n'a plus de copie que sur datanode3 ; `docker kill datanode3` le rend illisible |

### Mécanisme

1. **Cause racine : les adresses IP des conteneurs ne sont pas fixes.** Sans adresse déclarée, Docker donne au conteneur qui démarre la première adresse libre du réseau. Relancer deux conteneurs dans un autre ordre que celui de leur arrêt échange leurs adresses.
2. **Le NameNode repère un DataNode par son identifiant (UUID) mais aussi par son adresse IP et son port.** Quand datanode2 s'inscrit avec l'IP que datanode3 avait jusque-là, le NameNode croit qu'un nœud en remplace un autre (`is replaced by`) et retire l'ancien descripteur. Après les deux réinscriptions, le stockage de datanode2 est rattaché à deux descripteurs.
3. **Chaque bloc semble alors avoir 4 copies.** Le NameNode supprime la copie « en trop », la vraie copie de datanode2 (1 557 suppressions), et garde l'entrée fantôme dans sa carte.
4. **fsck lit la carte du NameNode, pas les disques** : il compte la copie fantôme et annonce 3 copies. Aucun contrôle ne voit que les données ne survivent plus qu'à une seule panne de DataNode.

### Facteurs aggravants

- Rien ne compare le nombre de blocs de chaque DataNode, alors que l'écart (213 contre 1 788) était visible dans `hdfs dfsadmin -report`.
- Le test du lot 7 et la simulation du lot 8 vérifiaient leur état de départ avec fsck (« 3,0 copies en moyenne »), justement le chiffre faussé.
- Les journaux du NameNode signalaient l'anomalie (`is replaced by`) en niveau INFO, sans alerte.

## 5. Correction

| Heure | Action | Résultat |
|---|---|---|
| 21:10 | arrêt de la simulation, **datanode3 laissé arrêté**, preuves enregistrées | - |
| 21:11 | `docker restart namenode`, datanode3 toujours arrêté. Un NameNode qui démarre n'a aucune carte : il la reconstruit à partir des rapports complets des DataNodes, donc des seules copies réelles. Garder datanode3 arrêté mesure l'exposition réelle à sa panne | fsck **CORRUPT** : 5 blocs manquants, 1 580 sous-répliqués, 1,0 copie en moyenne (preuve 7). Le NameNode reste en mode sans échec (1 788 blocs signalés sur 1 793, seuil 99,9 %) |
| 21:15:01 | `docker start datanode3` | inscription en 1 s, sans `is replaced by` ni `Removing a node` ; ses 1 780 blocs ramènent les 5 manquants ; fin du mode sans échec à 21:15:32 : `UnderReplicatedBlocks has 1584 blocks` |
| 21:15 à 21:38 | re-réplication automatique vers datanode2 : 1 584 blocs en 23 min, environ 70 par minute ([`rereplication.txt`](incident/rereplication.txt)) | fsck `HEALTHY`, 0 bloc sous-répliqué, 3,0 copies en moyenne, 1 855 blocs sur chaque DataNode |

Aucune donnée perdue : les 5 blocs sans copie vivante étaient tous sur le disque de datanode3, relancé intact.

## 6. Validation

**La correction** ([`etat_apres_correction.txt`](incident/etat_apres_correction.txt), 21:38) :

| Contrôle | Avant correction | Après |
|---|---|---|
| fsck | `HEALTHY` (faux), 3,0 copies | `HEALTHY`, 3,0 copies, 0 sous-répliqué, 0 manquant |
| Blocs par DataNode (NameNode) | 213 / 1 788 / 1 780 | 1 855 / 1 855 / 1 855 |
| Blocs répliqués sur le disque de datanode2 | 8 | 1 650 (1 651 et 1 647 sur les deux autres, l'écart venant de suppressions en attente) |
| Blocs qui citent deux fois le même DataNode | 15 | 0 |
| Fichier de test de 300 Mo relu | illisible | md5 `e29d3b20…`, **celui d'avant l'incident** |
| Jeu Parquet relu par Spark | job en échec | 6 000 000 lignes, empreinte `3531166057782173163`, **celle d'avant l'incident** |

**La prévention** : conteneurs recréés à 21:39 avec la nouvelle image et les adresses fixes (`docker compose down` sans `-v`, puis `up` : les données HDFS sont conservées). Le NameNode applique les nouveaux réglages (`hdfs getconf` : `avoid.read.stale.datanode = true`, `avoid.write.stale.datanode = true`, seuil 30 s). La séquence qui a déclenché l'incident, rejouée deux fois de suite ([`validation_ip_fixes.txt`](incident/validation_ip_fixes.txt)) :

```
avant      : datanode1 172.28.0.11 datanode2 172.28.0.12 datanode3 172.28.0.13
relance 1  : datanode1 172.28.0.11 datanode2 172.28.0.12 datanode3 172.28.0.13 ; DataNodes vivants : 3
relance 2  : datanode1 172.28.0.11 datanode2 172.28.0.12 datanode3 172.28.0.13 ; DataNodes vivants : 3
Lignes « is replaced by » (un DataNode prend l'adresse d'un autre, signature de l'incident) : 0
Blocs par DataNode : datanode1 1858, datanode2 1858, datanode3 1858
Blocs citant deux fois le même DataNode : 0
```

Les 4 lignes `Removing a node` du journal sont des réinscriptions normales : chacune est suivie de `Adding a new node` **à la même adresse**.

**La panne, simulée à nouveau sur le cluster corrigé** ([`panne/journal.txt`](panne/journal.txt)) :

| | Premier essai, 20:46 (avant la prévention) | Validation, 21:41 (cluster corrigé) |
|---|---|---|
| Contrôle de départ | aucun | carte cohérente, 1 861 blocs sur chaque DataNode, lecture de référence sans avertissement |
| Lectures du fichier pendant la fenêtre « stale » (datanode3 tué, pas encore déclaré mort) | identiques, **61 s**, `I/O error constructing remote block reader` | identiques, **1 à 2 s**, 0 avertissement (3 lectures) |
| Job Spark pendant cette fenêtre | identique, lecture en 21 s (job complet 30 s) | identique, lecture en 4,9 s (job complet 40 s : le surplus est hors de la lecture, au démarrage et à l'arrêt de l'application) |
| Écriture de 64 Mo pendant la panne | 2 copies | 2 copies |
| datanode3 déclaré mort | 630 s | 632 s (calcul : 630 s) ; copies retirées 24 s plus tard |
| Après retrait des copies | non mesuré | lisible, 2 copies par bloc ; le NameNode ne peut pas recréer la 3e, faute de 3e nœud vivant |
| Retour à 3 copies après la relance | 14 s | 4 s, y compris le fichier écrit pendant la panne |
| Bilan | aucune indisponibilité | **aucune indisponibilité** : toutes les lectures sont identiques à la référence |

Le premier essai tournait déjà sur la carte fausse ; il a réussi parce que ses données venaient d'être écrites et que leurs copies existaient encore toutes. Ses 5 blocs de test figurent ensuite parmi les 15 qui citent deux fois datanode2. La comparaison vaut donc pour la fenêtre « stale », pas pour la cause de l'incident.

L'écriture pendant la panne montre la limite du réglage d'écriture : à 21:43:33, le NameNode place encore datanode3 dans la chaîne d'écriture (`allocate … replicas=172.28.0.11, 172.28.0.12, 172.28.0.13`). Avec 3 DataNodes pour 3 copies, il ne trouve que 2 nœuds sains, abandonne la contrainte et refait son choix sans elle (`Failed to place enough replicas`). C'est le client qui écarte datanode3 (`firstBadLink as 172.28.0.13:9866`, `Excluding datanode`) et termine avec 2 copies, trois secondes plus tard. Sur un cluster plus grand que le facteur de réplication, le NameNode aurait choisi un autre nœud.

## 7. Prévention

| Mesure | Ce qu'elle empêche | Où |
|---|---|---|
| **IP fixes** : sous-réseau `172.28.0.0/24` déclaré, une adresse par conteneur (`.10` NameNode, `.11` à `.13` DataNodes…) | la cause racine : un DataNode garde son adresse quel que soit l'ordre des relances | [`docker/docker-compose.yml`](../../docker/docker-compose.yml) |
| **Contrôle de cohérence avant toute simulation** : arrêt si un bloc cite deux fois le même DataNode ; avertissement si les comptes de blocs des DataNodes diffèrent de plus de 2 % | mesurer une « panne » sur une carte déjà fausse ; l'incident aurait été vu à 20:46 | [`scripts/simuler_panne_datanode.sh`](../../scripts/simuler_panne_datanode.sh) (étape 0) |
| **DataNodes « stale » évités** : un DataNode muet depuis 30 s passe en dernier pour les lectures ; pour les écritures, il est évité tant qu'il reste assez de nœuds sains | les lectures de 61 s au lieu de 1 à 2 s pendant les 630 s qui précèdent la déclaration de mort (mesuré au premier essai, puis à la validation). Pour l'écriture, sans effet sur ce cluster : 3 DataNodes pour 3 copies, il n'y a pas de nœud de rechange (voir la validation) | [`docker/conf/hdfs-site.xml`](../../docker/conf/hdfs-site.xml) |
| **Relance automatique** des DataNodes (`restart: unless-stopped`) ; un arrêt volontaire (`docker stop`) reste respecté | une panne de processus qui dure jusqu'à une intervention manuelle | [`docker/docker-compose.yml`](../../docker/docker-compose.yml) |
| **Procédure** : après toute relance de DataNode, comparer les comptes de blocs (`hdfs dfsadmin -report | grep "Num of Blocks"`) et chercher `is replaced by` dans `docker logs namenode` ; si l'un des deux est anormal, `docker restart namenode` | une carte fausse qui reste en place pendant des heures | cette fiche ; README, étape 11 |

La documentation du lot 7 signale que son test de panne double a déclenché cet incident ([`LOT7_PERFORMANCE.md`](../LOT7_PERFORMANCE.md)).

## 8. Ce que l'incident apprend

- **« HEALTHY » dans fsck veut dire : la carte du NameNode est saine.** Ce n'est pas une mesure des disques. Une redondance se vérifie aussi par un recoupement indépendant : comptes par DataNode, lecture réelle pendant une panne.
- **Une panne simulée ne vaut que si l'état de départ est vérifié.** Le premier essai, réussi, aurait pu servir de preuve alors que le cluster était déjà dégradé.
- **Les conteneurs ne sont pas des machines** : leur adresse change à chaque relance, sauf si on la fixe. Les logiciels conçus pour des serveurs à adresse stable, comme HDFS, doivent recevoir des adresses fixes.
