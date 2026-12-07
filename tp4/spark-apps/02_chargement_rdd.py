from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-02-Chargement-RDD").getOrCreate()
sc = spark.sparkContext

rdd = sc.textFile("hdfs:///user/<nom>/spark-input/fichier.txt")
print("Premières lignes :", rdd.take(5))
print("Nombre de lignes :", rdd.count())
print("Nombre de partitions :", rdd.getNumPartitions())

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
