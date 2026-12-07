from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, avg, count
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-11-Manipulation-DataFrame").getOrCreate()
sc = spark.sparkContext

data = [
    (1, "A", 100),
    (2, "B", 200),
    (3, "A", 150),
    (4, "C", 300),
    (5, "B", 250)
]
df = spark.createDataFrame(data, ["id", "categorie", "montant"])

print("Sélection :")
df.select("id", "montant").show()

print("Filtrage :")
df.filter(col("montant") > 100).show()

print("Ajout d'une colonne :")
df2 = df.withColumn("montant_ttc", col("montant") * 1.19)
df2.show()

print("Agrégation par catégorie :")
result = df.groupBy("categorie").agg(
    count("*").alias("nombre"),
    sum("montant").alias("total"),
    avg("montant").alias("moyenne")
)
result.show()

print("Tri par montant décroissant :")
df.orderBy(col("montant").desc()).show()

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
