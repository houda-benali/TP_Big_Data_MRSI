from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-13-Plans-Execution").getOrCreate()
sc = spark.sparkContext

data = [
    (1, "A", 100),
    (2, "B", 200),
    (3, "A", 150),
    (4, "C", 300),
    (5, "B", 250)
]
df = spark.createDataFrame(data, ["id", "categorie", "montant"])

result = df.filter(col("montant") > 100).groupBy("categorie").agg(
    sum("montant").alias("total")
)

print("Plan physique :")
result.explain()
print("Plans détaillés :")
result.explain(True)

print("Résultats :")
result.show()

print("Plans détaillés :")
result.explain("formatted")

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
