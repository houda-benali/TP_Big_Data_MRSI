from pyspark import SparkContext
import re
from time import sleep  

# Initialisation du contexte Spark
sc = SparkContext("yarn", "Top10WordsOptimized")

# Stop words
stop_words = {"the", "a", "an", "and", "or", "but", "in", "on", "at", "to", "for", "of", "with", "by", "is", "its", "are", "was", "were", "be", "been", "that", "can", "it", "be"}

# Chargement du fichier texte
lines_rdd =

# 1. Nettoyage des lignes : suppression ponctuation et mise en minuscules
cleaned_lines_rdd = lines_rdd.map(lambda line: re.sub(r'[^a-zA-Z\s]', '', line.lower()))

# 2. Split des lignes en mots individuels
words_rdd =

# 3. Filtrage des stop words
meaningful_words_rdd =

# 4. Transformation en paires (mot, 1)
word_pairs_rdd =

# 5. Réduction par clé pour compter les occurrences
word_counts_rdd =

# 6. Récupération des top 10 mots
top_10 = word_counts_rdd.takeOrdered(10, key=lambda x: -x[1])

# Affichage des résultats
print("\n" + "*"*50)
print("TOP 10 WORDS ")
print("*"*50)
for i, (word, count) in enumerate(top_10, 1):
    print(f"{i:2d}. {word:<15} : {count:>3} occurrences")
print("*"*50)

# Garder le contexte Spark actif
print("L'application est terminée, mais le Spark UI est toujours accessible.")
print("Arrêtez le script (Ctrl+C) pour fermer le contexte Spark.")
try:
    while True:
        sleep(10)  # Attend indéfiniment
except KeyboardInterrupt:
    print("Arrêt de l'application.")
    sc.stop()
