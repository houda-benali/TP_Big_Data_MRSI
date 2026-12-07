from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-18-Lecture-Resultats").getOrCreate()
sc = spark.sparkContext

result = spark.read.option("header", True).option("inferSchema", True).csv(
    "hdfs:///user/<nom>/spark-results"
)

result.show(truncate=False)
result.printSchema()

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
