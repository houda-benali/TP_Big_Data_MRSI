from pyspark.sql import SparkSession
from time import sleep, perf_counter

spark = SparkSession.builder.appName("TP-Spark-15-Mesure-Performances").getOrCreate()
sc = spark.sparkContext

rdd = sc.parallelize(range(1, 1000001), 4)
times = []

for i in range(5):
    start = perf_counter()
    total = rdd.sum()
    elapsed = perf_counter() - start
    times.append(elapsed)
    print(f"Exécution {i + 1} : {elapsed:.4f} secondes")

print("Somme :", total)
print("Temps moyen :", sum(times) / len(times))

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
