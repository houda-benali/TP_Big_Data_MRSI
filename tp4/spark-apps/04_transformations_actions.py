from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-04-Transformations-Actions").getOrCreate()
sc = spark.sparkContext

rdd = sc.parallelize([
    "Apache Spark",
    "Hadoop MapReduce",
    "Big Data",
    "Traitement distribué"
])

rdd_upper = rdd.map(lambda x: x.upper())
rdd_filtered = rdd.filter(lambda x: len(x) > 10)
rdd_words = rdd.flatMap(lambda x: x.split())

print("Les transformations sont définies.")
print("Résultat majuscules :", rdd_upper.collect())
print("Résultat du filtrage :", rdd_filtered.collect())
print("Résultat du découpage :", rdd_words.collect())

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
