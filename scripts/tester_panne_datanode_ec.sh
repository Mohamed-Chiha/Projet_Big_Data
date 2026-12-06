#!/bin/bash
# Lot 7 : réplication 3 contre erasure coding face à la panne de DataNodes.
# À lancer depuis la MACHINE HÔTE (pas dans un conteneur : il faut `docker stop`), après comparer_erasure_coding.sh.
#   bash scripts/tester_panne_datanode_ec.sh
# Arrête d'abord 1 DataNode, puis 2, relit à chaque fois les deux dossiers et compare à la lecture de référence.
# Les DataNodes sont toujours relancés à la fin, même si le script s'interrompt.
# Sortie : à l'écran et dans docs/lot7/ec/panne.txt.
# Ce n'est pas la fiche d'incident du lot 8 : on mesure ici ce que chaque mode de stockage supporte.
# Lot 8 : avant les adresses IP fixes de docker-compose.yml, la relance de deux DataNodes à la fois leur
# faisait échanger leurs IP, et le NameNode supprimait des copies réelles (docs/lot8/FICHE_INCIDENT_DATANODE.md).
set -u
cd "$(dirname "$0")/.."
B=/tmp/bench7_ec
VIVANTS_ATTENDUS=3
SORTIE=docs/lot7/ec/panne.txt
mkdir -p "$(dirname "$SORTIE")"
exec > >(tee "$SORTIE") 2>&1

hdfs() { docker exec client hdfs "$@" 2>/dev/null; }
empreinte() {   # empreinte <dossier> <délai max en s> : md5 de tout le contenu lu, ou « illisible »
  local debut=$(date +%s) md5
  md5=$(docker exec client bash -c "timeout $2 hdfs dfs -cat $B/$1/part-*.parquet 2>/dev/null | md5sum | cut -c1-32")
  local duree=$(( $(date +%s) - debut ))
  if [ "$md5" = "$REFERENCE_VIDE" ] || [ -z "$md5" ]; then echo "illisible ($duree s)"; else echo "$md5 ($duree s)"; fi
}
vivants() { hdfs dfsadmin -report | grep -m1 "Live datanodes" | grep -o "([0-9]*)" | tr -d '()'; }
attendre_datanodes() {
  for _ in $(seq 1 40); do
    [ "$(vivants)" = "$VIVANTS_ATTENDUS" ] && return 0
    sleep 3
  done
  return 1
}
# Résumé de fsck seulement : les lignes qui commencent par « / » détaillent chaque fichier
bilan_fsck() {
  hdfs fsck "$B" | grep -v "^/" \
    | grep -E "Status|Over-replicated|Under-replicated|Under-erasure-coded|Missing (blocks|block groups|replicas|internal)|Corrupt|Average block replication" \
    | sed 's/^ */  /'
}
# Un DataNode relancé se réinscrit puis renvoie la liste de ses blocs. Comme le NameNode ne l'a pas déclaré mort,
# il a gardé ses anciens emplacements : pendant un instant, fsck compte des blocs en trop (réplication moyenne 4,0)
# ou en moins. On attend le retour à l'état stable : rien de sous-répliqué, 3 copies en moyenne.
attendre_rapports_de_blocs() {
  local debut=$(date +%s) bilan
  for _ in $(seq 1 60); do
    bilan=$(bilan_fsck)
    if echo "$bilan" | grep -E "Over-replicated|Under-replicated|Under-erasure-coded" | grep -qv "	0 (0.0 %)" \
       || ! echo "$bilan" | grep -q "Average block replication:	3.0"; then
      sleep 2
    else
      echo "état stable $(( $(date +%s) - debut )) s après la relance"
      return 0
    fi
  done
  echo "ATTENTION : fsck n'est pas revenu à l'état stable après 120 s"
}
restaurer() {
  echo; echo "--- Relance des DataNodes"
  docker start datanode1 datanode2 datanode3 >/dev/null 2>&1
  attendre_datanodes && echo "3 DataNodes vivants" || echo "ATTENTION : tous les DataNodes ne sont pas revenus, voir docker ps"
}
trap restaurer EXIT

REFERENCE_VIDE=d41d8cd98f00b204e9800998ecf8427e
echo "Test du $(date '+%Y-%m-%d %H:%M') ; réplication 3 : $B/rep3_gros ; XOR-2-1 : $B/xor_gros (mêmes fichiers)"
echo
echo "=== Lecture de référence (3 DataNodes) ==="
REF_REP=$(empreinte rep3_gros 120); REF_XOR=$(empreinte xor_gros 120)
echo "rep3_gros : $REF_REP"; echo "xor_gros  : $REF_XOR"
MD5_REP=${REF_REP%% *}; MD5_XOR=${REF_XOR%% *}

for panne in "datanode3" "datanode3 datanode2"; do
  echo; echo "=== Arrêt de : $panne ==="
  docker stop $panne >/dev/null
  sleep 5
  # Le NameNode ne déclare un DataNode mort qu'après ~10 min sans signal : pendant le test il le croit
  # encore vivant, et le client perd du temps à le contacter avant de passer au suivant.
  echo "DataNodes que le NameNode croit vivants : $(vivants)"
  R=$(empreinte rep3_gros 240); X=$(empreinte xor_gros 240)
  [ "${R%% *}" = "$MD5_REP" ] && etat_r="lecture identique" || etat_r="ÉCHEC"
  [ "${X%% *}" = "$MD5_XOR" ] && etat_x="lecture identique" || etat_x="ÉCHEC"
  echo "réplication 3 : $etat_r  [$R]"
  echo "XOR-2-1       : $etat_x  [$X]"
  docker start datanode1 datanode2 datanode3 >/dev/null 2>&1
  attendre_datanodes || echo "DataNodes lents à revenir"
done

echo; echo "=== État des dossiers de test après relance ==="
attendre_rapports_de_blocs
bilan_fsck
