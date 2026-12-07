from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-06-Shuffle").getOrCreate()
sc = spark.sparkContext

rdd = sc.parallelize([
    "A", "B", "A", "C", "B", "A",
    "C", "B", "D", "A", "D", "C"
], 3)

pairs = rdd.map(lambda word: (word, 1))
counts = pairs.reduceByKey(lambda a, b: a + b)
print("Résultats :", counts.collect())

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
