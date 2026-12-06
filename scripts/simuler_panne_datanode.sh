#!/bin/bash
# Lot 8 : panne d'un DataNode sous réplication 3, avec les preuves de la fiche d'incident.
# À lancer depuis la MACHINE HÔTE (il faut `docker kill`), cluster démarré avec ses 3 DataNodes :
#   bash scripts/simuler_panne_datanode.sh             # 12 à 18 min, dont 11 à 16 min d'attente de la détection
#   COURT=1 SORTIE=docs/lot8/panne_prevention bash scripts/simuler_panne_datanode.sh   # 4 min, sans attendre la détection
# Étapes :
#   0. état de référence (après retour à l'état sain) : fsck, DataNodes vus par le NameNode, empreintes ;
#   1. panne brutale de datanode3 (docker kill = coupure de courant, pas un arrêt propre) ;
#   2. pendant la panne, AVANT que le NameNode ne s'en aperçoive : 3 lectures du fichier, un job Spark,
#      une écriture, fsck. Lectures à partir de T+35 s : le DataNode est alors « stale » (30 s sans signal) ;
#   3. attente de la détection : le rapport du NameNode le dit mort après 630 s, puis le NameNode
#      retire ses copies au passage suivant de sa vérification (toutes les 5 min) ;
#   4. pendant la panne, APRÈS retrait des copies : fsck, lectures, réparation impossible ;
#   5. correction : relance du DataNode, attente du retour à l'état sain ;
#   6. validation : fsck, mêmes empreintes qu'avant la panne.
# Sorties : $SORTIE, par défaut docs/lot8/panne/ (journal.txt, fsck_*.txt, rapport_*.txt, namenode.txt).
# Analyse : docs/lot8/FICHE_INCIDENT_DATANODE.md. Le DataNode est relancé même si le script s'interrompt.
# Données de test dans HDFS : /tmp/lot8_panne (à supprimer avec : hdfs dfs -rm -r -skipTrash /tmp/lot8_panne)
set -u
cd "$(dirname "$0")/.."
VICTIME=${VICTIME:-datanode3}
D=/tmp/lot8_panne
SORTIE=${SORTIE:-docs/lot8/panne}
COURT=${COURT:-0}
mkdir -p "$SORTIE"
exec > >(tee "$SORTIE/journal.txt") 2>&1

T_PANNE=0
horo() { if [ "$T_PANNE" -gt 0 ]; then printf "[%s, T+%ss]" "$(date +%H:%M:%S)" "$(( $(date +%s) - T_PANNE ))"; else printf "[%s]" "$(date +%H:%M:%S)"; fi; }
hdfs() { docker exec client hdfs "$@" 2>/dev/null; }
etl() { docker exec -e HADOOP_USER_NAME=etl client bash -c "cd /workspace && $1"; }
vivants() { hdfs dfsadmin -report | grep -m1 "Live datanodes" | grep -o "([0-9]*)" | tr -d '()'; }
morts() { local n; n=$(hdfs dfsadmin -report | grep -m1 "Dead datanodes" | grep -o "([0-9]*)" | tr -d '()'); echo "${n:-0}"; }

# Résumé de fsck (les lignes qui commencent par « / » détaillent chaque fichier)
CLES="Status|Total blocks|Minimally replicated|Over-replicated|Under-replicated|Mis-replicated|Default replication|Average block replication|Missing blocks|Corrupt blocks|Missing replicas|Number of data-nodes"
fsck_complet() {   # fsck_complet <nom> : sortie complète dans un fichier, résumé à l'écran
  hdfs fsck "$D" -files -blocks -locations > "$SORTIE/fsck_$1.txt"
  grep -v "^/" "$SORTIE/fsck_$1.txt" | grep -E "$CLES" | sed 's/^ */  /'
  echo "  blocs ayant une copie sur $VICTIME ($IP_VICTIME) : $(grep -o "$IP_VICTIME:9866" "$SORTIE/fsck_$1.txt" | wc -l | tr -d ' ')"
}
# Blocs dont la liste de copies cite deux fois le même DataNode : symptôme de l'incident du
# 6 décembre (FICHE_INCIDENT_DATANODE.md), une copie « fantôme » que fsck compte comme une vraie
copies_en_double() {
  hdfs fsck / -files -blocks -locations | awk '/DatanodeInfoWithStorage/ {
    n = split($0, p, "DatanodeInfoWithStorage\\["); delete vu
    for (i = 2; i <= n; i++) { split(p[i], a, ","); if (vu[a[1]]++) { d++; break } } } END { print d + 0 }'
}
fsck_resume() { hdfs fsck "$D" | grep -v "^/" | grep -E "$CLES"; }

rapport_noeuds() {   # rapport_noeuds <nom> : DataNodes vus par le NameNode
  hdfs dfsadmin -report > "$SORTIE/rapport_$1.txt"
  echo "  NameNode : $(vivants) DataNode(s) vivant(s), $(morts) mort(s)"
  echo "  blocs par DataNode : $(awk '/^Hostname:/ {h=$2} /^Num of Blocks:/ {printf "%s%s %s", s, h, $4; s=", "}' "$SORTIE/rapport_$1.txt")"
  awk -v h="$VICTIME" '/^Name:/ {nom=$0} /^Hostname:/ {hote=$2} /^Last contact:/ && hote==h {print "  " h " : dernier contact " substr($0, 15)}' "$SORTIE/rapport_$1.txt"
}

lire_fichier() {   # md5 du fichier de 3 blocs, durée, avertissements du client HDFS
  local debut md5 duree avert
  debut=$(date +%s)
  md5=$(etl "hdfs dfs -cat $D/fichier.bin 2>/tmp/lot8_cat.err | md5sum | cut -c1-32")
  duree=$(( $(date +%s) - debut ))
  # NativeCodeLoader : avertissement présent à chaque commande hdfs, sans rapport avec la panne
  avert=$(docker exec client bash -c "grep WARN /tmp/lot8_cat.err | grep -vc NativeCodeLoader")
  echo "  fichier.bin : md5 $md5, lu en $duree s, $avert avertissement(s) du client HDFS"
  [ "$avert" -gt 0 ] && docker exec client bash -c "grep WARN /tmp/lot8_cat.err | grep -v NativeCodeLoader | head -2" | cut -c1-260 | sed 's/^/    > /'
  DERNIER_MD5=$md5
  DUREES+=("$duree")
  if [ -n "${REF_MD5:-}" ] && [ "$md5" != "$REF_MD5" ]; then MD5_DIFF=1; fi
}

lire_spark() {   # job Spark sur YARN : lignes et empreinte du jeu Parquet
  local debut sortie
  debut=$(date +%s)
  sortie=$(etl "spark-submit scripts/lire_pendant_panne.py ${1:-compter} hdfs://namenode:8020$D/parquet 2>/tmp/lot8_spark.err" | grep LECTURE_SPARK)
  if [ -n "$sortie" ]; then
    echo "  Spark sur YARN : ${sortie#LECTURE_SPARK } (job complet : $(( $(date +%s) - debut )) s)"
    DERNIER_SPARK=$(echo "$sortie" | grep -o "lignes=[0-9]* empreinte=[-0-9]*")
  else
    echo "  Spark sur YARN : ÉCHEC"; docker exec client tail -5 /tmp/lot8_spark.err | sed 's/^/    > /'
    DERNIER_SPARK=ECHEC
  fi
}

comparer() {   # comparer <phase> : mêmes empreintes qu'avant la panne ?
  local f s
  [ "$MD5_DIFF" = 0 ] && f="identique" || f="DIFFÉRENT"   # toutes les lectures de la phase
  [ "$DERNIER_SPARK" = "$REF_SPARK" ] && s="identique" || s="DIFFÉRENT"
  echo "  => fichier $f, jeu Parquet $s à la référence"
  BILAN+=("| $1 | $f | $s | ${DUREES[*]:-} s |")
  [ "$f$s" = "identiqueidentique" ] || INDISPO+=("$1")
  DUREES=()
  MD5_DIFF=0
}

attendre_etat_stable() {   # plus aucun bloc sous- ou sur-répliqué, 3 copies en moyenne
  local debut b
  debut=$(date +%s)
  for _ in $(seq 1 90); do
    b=$(fsck_resume)
    if ! echo "$b" | grep -E "Over-replicated|Under-replicated" | grep -qv "	0 (0.0 %)" \
       && echo "$b" | grep -q "Average block replication:	3.0"; then
      echo "  état sain $(( $(date +%s) - debut )) s ${1:-après le retour du DataNode}"
      return 0
    fi
    sleep 2
  done
  echo "  ATTENTION : fsck n'est pas revenu à l'état sain après 180 s"
}

restaurer() {
  if [ "$(docker inspect -f '{{.State.Running}}' "$VICTIME" 2>/dev/null)" != "true" ]; then
    echo; echo "--- Sortie anticipée : relance de $VICTIME"
    docker start "$VICTIME" >/dev/null
  fi
  docker update --restart "${POLITIQUE:-no}" "$VICTIME" >/dev/null 2>&1
}
trap restaurer EXIT
BILAN=()
INDISPO=()
DUREES=()
MD5_DIFF=0

echo "Simulation de panne du $(date '+%Y-%m-%d %H:%M') ; victime : $VICTIME ; données de test : $D$([ "$COURT" = 1 ] && echo ' ; version courte')"
echo "Lecture des DataNodes « stale » évitée : $(hdfs getconf -confKey dfs.namenode.avoid.read.stale.datanode) (seuil $(( $(hdfs getconf -confKey dfs.namenode.stale.datanode.interval) / 1000 )) s) ; écriture : $(hdfs getconf -confKey dfs.namenode.avoid.write.stale.datanode)"
echo "Réglages du NameNode : battement de cœur $(hdfs getconf -confKey dfs.heartbeat.interval) s, revérification $(( $(hdfs getconf -confKey dfs.namenode.heartbeat.recheck-interval) / 1000 )) s, réplication $(hdfs getconf -confKey dfs.replication)"
echo "=> un DataNode muet est déclaré mort après 2 x revérification + 10 x battement = 630 s"
if [ "$(vivants)" != "3" ]; then echo "Il faut 3 DataNodes vivants (docker ps)"; exit 1; fi
IP_VICTIME=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$VICTIME")

echo; echo "=== 0. Référence, 3 DataNodes $(horo) ==="
if ! hdfs dfs -test -e "$D/fichier.bin"; then
  echo "  création des données de test : fichier binaire de 300 Mo (3 blocs) et jeu Parquet de 6 M lignes"
  etl "hdfs dfs -mkdir -p $D && head -c 300M /dev/urandom | hdfs dfs -put -f - $D/fichier.bin" 2>/dev/null
  lire_spark generer
fi
# Juste après une écriture, des blocs peuvent n'avoir que 2 copies le temps que le NameNode
# en place une 3e (constaté au premier essai) : la référence doit partir d'un état sain
attendre_etat_stable "après l'écriture des données de test"
# Contrôle ajouté après l'incident : fsck peut se dire sain (3 copies en moyenne) alors que la carte
# des blocs du NameNode est fausse. Une panne simulée sur une telle carte mesure l'incident, pas la panne.
DOUBLES=$(copies_en_double)
if [ "$DOUBLES" -gt 0 ]; then
  echo "  ARRÊT : $DOUBLES bloc(s) dont la liste de copies cite deux fois le même DataNode : carte des blocs"
  echo "  du NameNode incohérente (docs/lot8/FICHE_INCIDENT_DATANODE.md). Correction : docker restart namenode,"
  echo "  puis attendre la fin du mode sans échec et de la re-réplication avant de relancer ce script."
  exit 1
fi
echo "  carte des blocs cohérente : aucun bloc ne cite deux fois le même DataNode"
lire_spark
REF_SPARK=$DERNIER_SPARK
lire_fichier; REF_MD5=$DERNIER_MD5
rapport_noeuds avant
# Réplication 3 sur 3 DataNodes : chacun porte une copie de chaque bloc, les comptes doivent être égaux
awk '/^Num of Blocks:/ {n[++k] = $4} END {min = max = n[1]; for (i in n) {if (n[i] < min) min = n[i]; if (n[i] > max) max = n[i]}
  if (max - min > max / 50) print "  ATTENTION : comptes de blocs très inégaux entre DataNodes (" min " contre " max "), voir FICHE_INCIDENT_DATANODE.md"}' "$SORTIE/rapport_avant.txt"
fsck_complet avant
BILAN+=("| Référence (3 DataNodes) | md5 ${REF_MD5:0:7} | ${REF_SPARK} | ${DUREES[*]:-} s |")
DUREES=()

echo; echo "=== 1. Panne : docker kill $VICTIME $(horo) ==="
# docker-compose.yml relance un DataNode qui plante (restart: unless-stopped) : on coupe cette
# relance automatique le temps du test, sinon la panne ne durerait que quelques secondes
POLITIQUE=$(docker inspect -f '{{.HostConfig.RestartPolicy.Name}}' "$VICTIME")
docker update --restart no "$VICTIME" >/dev/null
T_PANNE=$(date +%s)
docker kill "$VICTIME" >/dev/null
echo "  $VICTIME : $(docker inspect -f 'arrêté, code de sortie {{.State.ExitCode}} (137 = tué par SIGKILL)' "$VICTIME")"
sleep 3

echo; echo "=== 2. Pendant la panne, avant détection $(horo) ==="
rapport_noeuds pendant_avant_detection
fsck_complet pendant_avant_detection
while [ $(( $(date +%s) - T_PANNE )) -lt 35 ]; do sleep 1; done
echo "  $(horo) $VICTIME muet depuis plus de 30 s : « stale » pour le NameNode, toujours compté vivant"
# Le client lit chaque bloc sur une copie tirée au hasard parmi les 3 : 3 lectures pour voir la fréquence
for _ in 1 2 3; do lire_fichier; done
lire_spark
comparer "Panne, NameNode pas encore averti"
echo "  --- écriture d'un fichier de 64 Mo pendant la panne"
etl "head -c 64M /dev/urandom | hdfs dfs -put -f - $D/ecrit_pendant_panne.bin 2>/tmp/lot8_put.err"; echo "  code retour : $?"
docker exec client bash -c "grep -E 'WARN|Exception' /tmp/lot8_put.err | head -2" | cut -c1-260 | sed 's/^/    > /'
hdfs fsck "$D/ecrit_pendant_panne.bin" -files -blocks -locations | grep -o "Live_repl=[0-9]*" | sed 's/^/  copies du nouveau fichier : /'

if [ "$COURT" != 1 ]; then
echo; echo "=== 3. Attente de la détection par le NameNode $(horo) ==="
for i in $(seq 1 100); do
  [ "$(morts)" -ge 1 ] && break
  [ $((i % 6)) -eq 0 ] && echo "  $(horo) le NameNode voit encore $(vivants) DataNodes vivants"
  sleep 10
done
T_DETECTION=$(( $(date +%s) - T_PANNE ))
echo "  $(horo) rapport du NameNode : $VICTIME mort $T_DETECTION s après la panne (calcul : 630 s ; sondage toutes les 10 s)"
rapport_noeuds detection
fsck_complet detection
echo "  --- le NameNode a-t-il retiré les copies de $VICTIME ? (vérification des nœuds morts toutes les 5 min)"
for _ in $(seq 1 40); do
  [ "$(hdfs fsck "$D" -files -blocks -locations | grep -c "$IP_VICTIME:9866")" = "0" ] && break
  sleep 10
done
T_RETRAIT=$(( $(date +%s) - T_PANNE ))
echo "  $(horo) copies de $VICTIME retirées $T_RETRAIT s après la panne, $(( T_RETRAIT - T_DETECTION )) s après le rapport « mort »"
docker logs --since "$T_PANNE" namenode 2>&1 \
  | grep -E "removeDeadDatanode|lost heartbeat|Failed to place enough replicas|Not enough replicas" \
  | awk '!vu[$0 ~ /place enough/ ? "place" : $0 ~ /Not enough/ ? "notenough" : $0]++' | head -8 | cut -c1-300 > "$SORTIE/namenode.txt"
sed 's/^/    > /' "$SORTIE/namenode.txt"

echo; echo "=== 4. Pendant la panne, après retrait des copies $(horo) ==="
rapport_noeuds pendant_apres_retrait
fsck_complet pendant_apres_retrait
SOUS=$(fsck_resume | grep "Under-replicated" | awk '{print $3}')
lire_fichier
lire_spark
comparer "Panne, copies du DataNode retirées"
echo "  --- le NameNode peut-il recréer les copies manquantes ?"
sleep 30
echo "  blocs sous-répliqués : $SOUS juste après le retrait, $(fsck_resume | grep "Under-replicated" | awk '{print $3}') 30 s plus tard"
echo "  (réplication 3 avec 2 DataNodes vivants : il n'existe aucun 3e nœud où placer la copie manquante)"
fi

echo; echo "=== 5. Correction : relance de $VICTIME $(horo) ==="
T_RELANCE=$(date +%s)
docker start "$VICTIME" >/dev/null
for _ in $(seq 1 60); do [ "$(vivants)" = "3" ] && break; sleep 2; done
echo "  $VICTIME réinscrit auprès du NameNode $(( $(date +%s) - T_RELANCE )) s après la relance"
attendre_etat_stable

echo; echo "=== 6. Validation $(horo) ==="
rapport_noeuds apres
fsck_complet apres
lire_fichier
lire_spark
comparer "Après relance"
hdfs fsck "$D/ecrit_pendant_panne.bin" -files -blocks -locations | grep -o "Live_repl=[0-9]*" | sed 's/^/  copies du fichier écrit pendant la panne : /'

echo; echo "=== Bilan ==="
echo "| Phase | Fichier de 300 Mo | Jeu Parquet (Spark sur YARN) | Durées de lecture du fichier |"
echo "|---|---|---|---|"
printf "%s\n" "${BILAN[@]}"
[ "$COURT" != 1 ] && echo "Rapport « mort » après $T_DETECTION s, copies retirées après $T_RETRAIT s."
if [ ${#INDISPO[@]} -eq 0 ]; then
  echo "Indisponibilité des données : aucune."
else
  printf "Données illisibles ou différentes de la référence : %s\n" "$(IFS=';'; echo "${INDISPO[*]}")"
fi
