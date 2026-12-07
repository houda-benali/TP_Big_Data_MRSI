from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum
from time import sleep, perf_counter

spark = SparkSession.builder \
    .appName("TP-Spark-16-Comparaison-Cache") \
    .getOrCreate()

sc = spark.sparkContext

# Désactiver les messages INFO et DEBUG
sc.setLogLevel("ERROR")

# ==================================================
# 1. Création du DataFrame
# ==================================================

data = [
    (i, "A" if i % 3 == 0 else "B", i * 10)
    for i in range(1, 1000001)
]

df = spark.createDataFrame(
    data,
    ["id", "categorie", "montant"]
)

# Fonction d'agrégation
def traitement():
    return df.groupBy("categorie") \
        .agg(spark_sum("montant").alias("total")) \
        .collect()


# Fonction de mesure
def mesurer_execution(nombre, description):
    temps = []

    print(f"\n--- {description} ---")

    for i in range(nombre):
        start = perf_counter()

        resultat = traitement()

        duree = perf_counter() - start
        temps.append(duree)

        print(f"Exécution {i + 1} : {duree:.4f} secondes")

    moyenne = sum(temps) / len(temps)

    print(f"Temps moyen : {moyenne:.4f} secondes")

    return moyenne


# ==================================================
# 2. Situation 1 : Sans Cache
# ==================================================

print("\n======================================")
print("SITUATION 1 : SANS CACHE")
print("======================================")

temps_sans_cache = mesurer_execution(
    3,
    "Exécutions sans cache"
)


# ==================================================
# 3. Situation 2 : Avec Cache (Warm-up)
# ==================================================

print("\n======================================")
print("SITUATION 2 : AVEC CACHE")
print("======================================")

df.cache()

# Matérialisation du cache
start = perf_counter()
df.count()
temps_materialisation = perf_counter() - start

print(f"Temps de matérialisation du cache : "
      f"{temps_materialisation:.4f} secondes")

# Première exécution après matérialisation
start = perf_counter()

resultat = traitement()

temps_premiere = perf_counter() - start

print(f"Première exécution avec cache : "
      f"{temps_premiere:.4f} secondes")


# ==================================================
# 4. Situation 3 : Répétitions avec Cache
# ==================================================

print("\n======================================")
print("SITUATION 3 : CACHE ET RÉPÉTITIONS")
print("======================================")

temps_avec_cache = mesurer_execution(
    3,
    "Exécutions répétées avec cache"
)


# ==================================================
# 5. Comparaison des résultats
# ==================================================

print("\n======================================")
print("COMPARAISON FINALE")
print("======================================")

print(f"Sans cache                  : {temps_sans_cache:.4f} s")
print(f"Première exécution avec cache : {temps_premiere:.4f} s")
print(f"Cache + répétitions        : {temps_avec_cache:.4f} s")

gain = (
    (temps_sans_cache - temps_avec_cache)
    / temps_sans_cache
) * 100

print(f"\nGain de performance moyen : {gain:.2f} %")

print("\nConsulter l'onglet Storage de Spark UI.")


# ==================================================
# 6. Maintenir Spark UI accessible
# ==================================================

print("\nL'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")

try:
    while True:
        sleep(10)

except KeyboardInterrupt:
    print("Arrêt de l'application.")

    df.unpersist()
    spark.stop()

