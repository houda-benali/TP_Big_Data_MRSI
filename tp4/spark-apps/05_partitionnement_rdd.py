from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-05-Partitionnement").getOrCreate()
sc = spark.sparkContext

rdd = sc.parallelize(range(1, 101))
print("Nombre initial de partitions :", rdd.getNumPartitions())

rdd2 = rdd.repartition(4)
print("Partitions après repartition :", rdd2.getNumPartitions())

rdd3 = rdd2.coalesce(2)
print("Partitions après coalesce :", rdd3.getNumPartitions())
print("Nombre d'éléments :", rdd3.count())

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
