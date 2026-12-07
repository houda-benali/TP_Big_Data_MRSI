from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-10-Creation-DataFrame").getOrCreate()
sc = spark.sparkContext

data = [
    (1, "A", 100),
    (2, "B", 200),
    (3, "A", 150),
    (4, "C", 300),
    (5, "B", 250)
]

df = spark.createDataFrame(data, ["id", "categorie", "montant"])
df.show()
df.printSchema()

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
