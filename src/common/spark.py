from pyspark.sql import SparkSession


def creer_session(nom, conf):
    return (SparkSession.builder.appName(nom)
            .config("spark.sql.session.timeZone", "Europe/Paris")
            .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.sql.shuffle.partitions", conf["spark"]["shuffle_partitions"])
            .getOrCreate())