#!/bin/bash
# Lot 7 : réplication 3 contre erasure coding (EC), volume physique, fsck et vitesse de lecture.
# À lancer dans le conteneur client, en superutilisateur HDFS (root) : activer une politique EC demande ce droit.
#   docker exec client bash /workspace/scripts/comparer_erasure_coding.sh
# Prérequis : `lancer_lot7.sh preparer` a écrit les jeux sous /tmp/bench7.
# Sortie : tableau à l'écran, fsck dans docs/lot7/ec/, durées de lecture dans docs/lot7/resultats.json.
# La tolérance aux pannes se teste ensuite depuis la machine hôte : scripts/tester_panne_datanode_ec.sh
set -e
cd /workspace
B=/tmp/bench7_ec
SRC_GROS=/tmp/bench7/parquet_snappy        # 17 fichiers de ~25 Mo
SRC_PETITS=/tmp/bench7/parquet_mois_naif   # 192 fichiers de ~0,5 Mo, en dossiers annee_mois=...
SORTIE=docs/lot7/ec
mkdir -p "$SORTIE"
ms() { date +%s%3N; }
octets() { hdfs dfs -du -s "$1" | awk '{print $1}'; }
physique() { hdfs dfs -du -s "$1" | awk '{print $2}'; }

echo "=== Politiques d'erasure coding du cluster ==="
hdfs ec -enablePolicy -policy XOR-2-1-1024k 2>&1 | grep -v NativeCodeLoader || true
hdfs ec -enablePolicy -policy RS-3-2-1024k 2>&1 | grep -v NativeCodeLoader || true
hdfs ec -listPolicies 2>&1 | grep -v NativeCodeLoader | tee "$SORTIE/politiques.txt"
echo "DataNodes vivants : $(hdfs dfsadmin -report 2>/dev/null | grep -m1 'Live datanodes' )"

echo
echo "=== Préparation des dossiers ==="
hdfs dfs -rm -r -f -skipTrash "$B" >/dev/null 2>&1 || true
for d in rep3_gros xor_gros rs63_gros rep3_petits xor_petits; do hdfs dfs -mkdir -p "$B/$d"; done
hdfs ec -setPolicy -path "$B/xor_gros"    -policy XOR-2-1-1024k 2>&1 | grep -v NativeCodeLoader
hdfs ec -setPolicy -path "$B/xor_petits"  -policy XOR-2-1-1024k 2>&1 | grep -v NativeCodeLoader
hdfs ec -setPolicy -path "$B/rs63_gros"   -policy RS-6-3-1024k  2>&1 | grep -v NativeCodeLoader

declare -A ECRITURE
copier() {   # copier <nom> <source> : durée d'écriture en ms dans ECRITURE[nom]
  local debut=$(ms)
  if hdfs dfs -cp "$2/*" "$B/$1/" >"/tmp/ec_cp_$1.log" 2>&1; then
    ECRITURE[$1]=$(( $(ms) - debut ))
  else
    ECRITURE[$1]=ECHEC
  fi
}
echo "=== Copie des mêmes données dans chaque mode de stockage ==="
# Échauffement : une première lecture met les sources en cache. Sans elle, la première copie (réplication 3)
# lit la source à froid et paraît 3 fois plus lente que la suivante (mesuré : 8,1 s contre 2,6 s).
hdfs dfs -cat "$SRC_GROS/*.parquet" > /dev/null 2>&1
hdfs dfs -cat "$SRC_PETITS/*/*.parquet" > /dev/null 2>&1
copier rep3_gros "$SRC_GROS"
copier xor_gros "$SRC_GROS"
copier rs63_gros "$SRC_GROS"
copier rep3_petits "$SRC_PETITS"
copier xor_petits "$SRC_PETITS"
hdfs dfs -chmod -R 755 "$B" 2>/dev/null || true
echo "RS-6-3 sur 3 DataNodes :"
if [ "${ECRITURE[rs63_gros]}" = "ECHEC" ]; then
  grep -m2 "required nodes" /tmp/ec_cp_rs63_gros.log | cut -c1-220 | sed 's/^/  /' | tee "$SORTIE/rs63_refuse.txt"
else
  echo "  accepté (inattendu avec 3 DataNodes)"
fi

echo
echo "=== Volume physique (hdfs dfs -du : taille, espace disque consommé avec toutes les copies) ==="
{
  printf "%-14s %9s %14s %8s %12s\n" "Mode" "Taille Mo" "Physique Mo" "Facteur" "Écriture s"
  for d in rep3_gros xor_gros rep3_petits xor_petits; do
    t=$(octets "$B/$d" 2>/dev/null); p=$(physique "$B/$d" 2>/dev/null)
    awk -v n="$d" -v t="$t" -v p="$p" -v e="${ECRITURE[$d]}" \
      'BEGIN { printf "%-14s %9.1f %14.1f %8.2f %12.1f\n", n, t/1048576, p/1048576, p/t, e/1000 }'
  done
} | tee "$SORTIE/volume_physique.txt"

echo
echo "=== fsck : blocs et placement ==="
for d in rep3_gros xor_gros rep3_petits xor_petits; do
  hdfs fsck "$B/$d" -files -blocks -locations 2>/dev/null | sed -n '/^Status:/,$p' > "$SORTIE/fsck_$d.txt"
  echo "--- $d"
  grep -E "Status|Total size|Total files|Total blocks|Total block groups|Average block replication|Number of data-nodes|Erasure|Replicated Blocks" "$SORTIE/fsck_$d.txt" | sed 's/^ */  /'
done
# Un fichier en détail : où sont rangés les blocs ?
f_rep=$(hdfs dfs -ls "$B/rep3_gros" | awk '/parquet/ {print $NF; exit}')
f_ec=$(hdfs dfs -ls "$B/xor_gros" | awk '/parquet/ {print $NF; exit}')
hdfs fsck "$f_rep" -files -blocks -locations 2>/dev/null | grep -v "^$" | head -12 > "$SORTIE/fsck_fichier_rep3.txt"
hdfs fsck "$f_ec"  -files -blocks -locations 2>/dev/null | grep -v "^$" | head -12 > "$SORTIE/fsck_fichier_xor.txt"
echo "--- un fichier sous réplication 3"; cat "$SORTIE/fsck_fichier_rep3.txt" | cut -c1-230
echo "--- le même fichier sous XOR-2-1"; cat "$SORTIE/fsck_fichier_xor.txt" | cut -c1-230

echo
echo "=== Lecture par Spark sur YARN (toutes les colonnes, médiane de 3) ==="
rm -f /tmp/src.zip; python3 -m zipfile -c /tmp/src.zip src
HADOOP_USER_NAME=etl spark-submit --py-files /tmp/src.zip src/performance/run_performance.py lecture \
  --dossiers "rep3_gros=$B/rep3_gros,xor_gros=$B/xor_gros,rep3_petits=$B/rep3_petits,xor_petits=$B/xor_petits" 2>/tmp/lot7_lecture.log \
  | grep LECTURE || { tail -20 /tmp/lot7_lecture.log; exit 1; }
echo "[OK] mesures écrites ; dossiers de test : $B (à supprimer avec : hdfs dfs -rm -r -skipTrash $B)"
