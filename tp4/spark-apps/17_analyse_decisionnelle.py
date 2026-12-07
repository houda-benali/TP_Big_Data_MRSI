from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, avg, count
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-17-Analyse-Decisionnelle").getOrCreate()
sc = spark.sparkContext

# Désactiver les messages INFO et DEBUG
sc.setLogLevel("ERROR")

df = spark.read.option("header", True).option("inferSchema", True).csv(
    "hdfs:///user/<nom>/spark-input/dataset.csv"
)

print("Aperçu des données :")
df.show(10, truncate=False)
print("Schéma :")
df.printSchema()
print("Nombre de lignes :", df.count())

# Adapter les colonnes categorie et montant au jeu de données utilisé.
df_clean = df.dropna().dropDuplicates()
print("Nombre de lignes après nettoyage :", df_clean.count())

result = df_clean.groupBy("categorie").agg(
    count("*").alias("nombre"),
    sum("montant").alias("total"),
    avg("montant").alias("moyenne")
)

print("Indicateurs calculés :")
result.show()

classement = result.orderBy(col("total").desc())
print("Classement des catégories :")
classement.show()

print("Plan d'exécution :")
classement.explain(True)

classement.write.mode("overwrite").option("header", True).csv(
    "hdfs:///user/<nom>/spark-results"
)
print("Résultats enregistrés dans HDFS.")

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
