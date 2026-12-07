from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-01").getOrCreate()
sc = spark.sparkContext

print("Version Spark :", spark.version)
print("Application ID :", sc.applicationId)
print("Master :", sc.master)
print("Application Name :", sc.appName)


print("Spark UI URL:", spark.sparkContext.uiWebUrl)
print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
