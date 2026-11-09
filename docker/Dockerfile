# Point de départ : Ubuntu avec Java 11 (Hadoop et Spark ont besoin de Java)
FROM eclipse-temurin:11-jdk-jammy

# Outils de base + Python et pip (pour PySpark et les tests)
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip curl procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sf /usr/bin/python3 /usr/bin/python \
 && pip3 install --no-cache-dir pyyaml pytest

# Télécharger Hadoop et l'installer dans /opt/hadoop
RUN curl -fsSL https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz \
    | tar -xz -C /opt && mv /opt/hadoop-3.3.6 /opt/hadoop

# Télécharger Spark (version compatible Hadoop 3) et l'installer dans /opt/spark
RUN curl -fsSL https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz \
    | tar -xz -C /opt && mv /opt/spark-3.5.1-bin-hadoop3 /opt/spark

# Dire au système où se trouvent Hadoop et Spark
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin:$PATH

# Autoriser les services Hadoop et YARN à tourner en root dans le conteneur
ENV HDFS_NAMENODE_USER=root \
    HDFS_DATANODE_USER=root \
    YARN_RESOURCEMANAGER_USER=root \
    YARN_NODEMANAGER_USER=root

# Copier notre configuration et notre script de démarrage
COPY conf/core-site.xml conf/hdfs-site.xml conf/yarn-site.xml conf/mapred-site.xml /opt/hadoop/etc/hadoop/
COPY conf/spark-defaults.conf /opt/spark/conf/
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
