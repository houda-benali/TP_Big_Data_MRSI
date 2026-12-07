from pyspark.sql import SparkSession
from pyspark.sql.functions import sum
from time import sleep, perf_counter

spark = SparkSession.builder.appName("TP-Spark-14-Comparaison-RDD-DataFrame").getOrCreate()
sc = spark.sparkContext

data = [
    (i, "A" if i % 3 == 0 else "B", i * 10)
    for i in range(1, 100001)
]
df = spark.createDataFrame(data, ["id", "categorie", "montant"])

# Traitement avec RDD
rdd = df.rdd.map(lambda row: (row["categorie"], row["montant"]))

start = perf_counter()
result_rdd = rdd.reduceByKey(lambda a, b: a + b).collect()
time_rdd = perf_counter() - start

# Traitement avec DataFrame
start = perf_counter()
result_df = df.groupBy("categorie").agg(
    sum("montant").alias("total")
).collect()
time_df = perf_counter() - start

print("Résultat RDD :", result_rdd)
print("Temps RDD :", time_rdd, "secondes")
print("Résultat DataFrame :", result_df)
print("Temps DataFrame :", time_df, "secondes")

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
