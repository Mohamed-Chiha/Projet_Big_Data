# Point de départ : Ubuntu avec Java 11 (Hadoop a besoin de Java)
FROM eclipse-temurin:11-jdk-jammy

# Outils de base + Python (pour PySpark plus tard)
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 curl procps \
 && rm -rf /var/lib/apt/lists/*

# Télécharger Hadoop et l'installer dans /opt/hadoop
RUN curl -fsSL https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz \
    | tar -xz -C /opt && mv /opt/hadoop-3.3.6 /opt/hadoop

# Dire au système où se trouve Hadoop
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:$PATH

# Autoriser les services Hadoop et YARN à tourner en root dans le conteneur
ENV HDFS_NAMENODE_USER=root \
    HDFS_DATANODE_USER=root \
    YARN_RESOURCEMANAGER_USER=root \
    YARN_NODEMANAGER_USER=root

# Copier notre configuration et notre script de démarrage
COPY conf/core-site.xml conf/hdfs-site.xml conf/yarn-site.xml conf/mapred-site.xml /opt/hadoop/etc/hadoop/
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
