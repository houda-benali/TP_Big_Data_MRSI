from pyspark.sql import SparkSession
from time import sleep

spark = SparkSession.builder.appName("TP-Spark-03-WordCount-RDD").getOrCreate()
sc = spark.sparkContext

rdd = sc.textFile("hdfs:///user/<nom>/spark-input/spark.txt")
words = rdd.flatMap(lambda line: line.split())
pairs = words.map(lambda word: (word, 1))
counts = pairs.reduceByKey(lambda a, b: a + b)

print("Résultats WordCount :", counts.collect())
#print("Dix premiers résultats :", counts.take(10))
#print("Mots les plus fréquents :", counts.sortBy(lambda x: x[1], ascending=False).take(10))

print("Spark UI URL:", spark.sparkContext.uiWebUrl)

print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
