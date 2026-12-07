from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-09-Chargement-DataFrame").getOrCreate()
sc = spark.sparkContext

df = spark.read.option("header", True).option("inferSchema", True).csv(
    "hdfs:///user/<nom>/spark-results/data.csv"
)

print("Schéma du DataFrame :")
df.printSchema()
print("Premières lignes :")
df.show(10, truncate=False)
print("Nombre de lignes :", df.count())
print("Colonnes :", df.columns)
print("Statistiques descriptives :")
df.describe().show()

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
