from pyspark.sql import SparkSession
from time import sleep
from pyspark import StorageLevel

spark = SparkSession.builder.appName("TP-Spark-08-Cache-RDD").getOrCreate()
sc = spark.sparkContext

rdd = sc.parallelize(range(1, 1000001), 4)
rdd.cache()

print("Nombre d'éléments :", rdd.count())
print("RDD en cache :", rdd.is_cached)
print("Somme :", rdd.sum())
print("Consulter l'onglet Storage de Spark UI.")

# Exemple de persistance explicite :
# rdd.persist(StorageLevel.MEMORY_AND_DISK)

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    rdd.unpersist()
    sc.stop()
