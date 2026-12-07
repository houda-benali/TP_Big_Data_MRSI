
# Support technique — TP Apache Spark

Ce document regroupe les principales commandes Linux, Hadoop et PySpark nécessaires à la réalisation des différentes parties du TP.

---

# Partie 1 — Prise en main de l'environnement Spark

## 1.1. Démarrage de l'environnement

### Vérification des conteneurs Docker

```bash
docker compose ps
```

### Accès au conteneur Spark

```bash
docker compose exec -it spark bash
```

(Adapter le nom du conteneur à votre environnement.)

### Vérification des versions

```bash
java -version
spark-submit --version
pyspark --version
```

## 1.2. Vérification du cluster Hadoop

### Vérification de HDFS

```bash
hdfs dfsadmin -report
```

### Liste des nœuds YARN

```bash
yarn node -list
```

### Interfaces Web

- HDFS (Namenode): http://localhost:9871
- YARN (Ressource Manager) : http://localhost:8088
- Spark : http://localhost:4040

## 1.3. Première application Spark

### Lancement du shell PySpark

```bash
pyspark --master yarn
```

### Création d'une SparkSession

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TP-Spark") \
    .getOrCreate()

sc = spark.sparkContext
```

### Affichage des informations

```python
print("Version Spark :", spark.version)
print("Application ID :", sc.applicationId)
print("Master :", sc.master)
print("Application Name :", sc.appName)
```

### Arrêt de l'application

```python
spark.stop()
```

---

# Partie 2 — Traitement distribué avec les RDD : WordCount

## 2.1. Préparation des données dans HDFS

### Création d'un répertoire

```bash
hdfs dfs -mkdir -p /user/<nom>/spark-input
```

### Transfert d'un fichier vers HDFS

```bash
hdfs dfs -put file.txt /user/<nom>/spark-input/
```

### Consultation du contenu

```bash
hdfs dfs -ls /user/<nom>/spark-input/
hdfs dfs -cat /user/<nom>/spark-input/file.txt
```

## 2.2. Création et manipulation d'un RDD

### Chargement d'un fichier depuis HDFS

```python
rdd = sc.textFile("hdfs:///user/<nom>/spark-input/file.txt")
```

### Affichage des premières lignes

```python
rdd.take(5)
```

### Nombre d'éléments et de partitions

```python
rdd.count()
rdd.getNumPartitions()
```

## 2.3. Implémentation de WordCount

### Découpage des lignes en mots

```python
words = rdd.flatMap(lambda line: line.split())
```

### Association de chaque mot à la valeur 1

```python
pairs = words.map(lambda word: (word, 1))
```

### Agrégation des occurrences

```python
counts = pairs.reduceByKey(lambda a, b: a + b)
```

### Affichage des résultats

```python
counts.collect()
counts.take(10)
```

### Tri par fréquence décroissante

```python
counts.sortBy(lambda x: x[1], ascending=False).take(10)
```

---

# Partie 3 — Étude du modèle d'exécution des RDD

## 3.1. Transformations et actions

### Exemples de transformations

```python
rdd.map(lambda x: x.upper())

rdd.filter(lambda x: len(x) > 10)

rdd.flatMap(lambda x: x.split())
```

### Exemples d'actions

```python
rdd.collect()
rdd.count()
rdd.first()
rdd.take(10)
```

## 3.2. Observation du partitionnement

### Nombre de partitions

```python
rdd.getNumPartitions()
```

### Modification du nombre de partitions

```python
rdd2 = rdd.repartition(4)

rdd2.getNumPartitions()
```

### Réduction du nombre de partitions

```python
rdd3 = rdd.coalesce(2)
```

## 3.3. Observation du DAG, des Stages et des Tasks

### Interface Web Spark

http://localhost:4040

Consulter les onglets Jobs et Stages après l'exécution d'une action.

### Exemple d'opération nécessitant un Shuffle

```python
pairs = words.map(lambda word: (word, 1))

counts = pairs.reduceByKey(lambda a, b: a + b)

counts.collect()
```

### Autre exemple de Shuffle : Join

```python
rdd1 = sc.parallelize([("A", 1), ("B", 2)])
rdd2 = sc.parallelize([("A", 3), ("C", 4)])

result = rdd1.join(rdd2)

result.collect()
```

### Exemple de Narrow Transformation

```python
rdd2 = rdd.filter(lambda x: x != "")
```

## 3.4. Persistance des RDD

### Mise en cache

```python
rdd.cache()
```

### Déclenchement du calcul et matérialisation du cache

```python
rdd.count()
```

### Vérification de la persistance

```python
print(rdd.is_cached)
```

### Persistance avec un niveau de stockage

```python
from pyspark import StorageLevel

rdd.persist(StorageLevel.MEMORY_AND_DISK)
```

### Suppression du cache

```python
rdd.unpersist()
```

Consulter l'onglet Storage de Spark UI pour observer les données persistées.

---

# Partie 4 — Traitement des données avec les DataFrames

## 4.1. Création et chargement des DataFrames

### Chargement d'un fichier CSV depuis HDFS

```python
df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv("hdfs:///user/<nom>/spark-input/data.csv")
```

### Chargement d'un fichier JSON

```python
df = spark.read.json("hdfs:///user/<nom>/spark-input/data.json")
```

### Création d'un DataFrame à partir de données Python

```python
data = [
    (1, "A", 100),
    (2, "B", 200),
    (3, "A", 150)
]

df = spark.createDataFrame(
    data,
    ["id", "categorie", "montant"]
)
```

## 4.2. Exploration des données

### Affichage des données

```python
df.show()
df.show(truncate=False)
df.show(10)
```

### Affichage du schéma

```python
df.printSchema()
```

### Nombre de lignes et liste des colonnes

```python
df.count()
df.columns
```

### Statistiques descriptives

```python
df.describe().show()
```

## 4.3. Manipulation des DataFrames

### Sélection de colonnes

```python
df.select("id", "montant").show()
```

### Filtrage

```python
from pyspark.sql.functions import col

df.filter(col("montant") > 100).show()
```

### Ajout d'une colonne

```python
df2 = df.withColumn(
    "montant_ttc",
    col("montant") * 1.19
)
```

### Regroupement et agrégation

```python
from pyspark.sql.functions import sum, avg, count

df.groupBy("categorie").agg(
    count("*").alias("nombre"),
    sum("montant").alias("total"),
    avg("montant").alias("moyenne")
).show()
```

### Tri

```python
df.orderBy(col("montant").desc()).show()
```

## 4.4. Utilisation de Spark SQL

### Création d'une vue temporaire

```python
df.createOrReplaceTempView("ventes")
```

### Exécution d'une requête SQL

```python
result = spark.sql("""
    SELECT categorie,
           COUNT(*) AS nombre,
           SUM(montant) AS total
    FROM ventes
    GROUP BY categorie
""")

result.show()
```

## 4.5. Étude des plans d'exécution

### Affichage du plan physique

```python
result.explain()
```

### Affichage détaillé des plans

```python
result.explain(True)
```

Les principaux éléments à identifier :

- Parsed Logical Plan.
- Analyzed Logical Plan.
- Optimized Logical Plan.
- Physical Plan.

Consulter également l'onglet SQL de Spark UI.

---

# Partie 5 — Analyse et comparaison des performances : RDD et DataFrame

## 5.1. Mesure du temps d'exécution

### Utilisation du module time

```python
import time

start = time.perf_counter()

# Traitement à mesurer
result.count()

end = time.perf_counter()

print("Temps d'exécution :", end - start, "secondes")
```

Une action doit être exécutée pour déclencher réellement le calcul.

## 5.2. Comparaison des implémentations

### Exemple avec RDD

```python
start = time.perf_counter()

result_rdd = counts.collect()

time_rdd = time.perf_counter() - start
```

### Exemple avec DataFrame

```python
start = time.perf_counter()

result_df = df.groupBy("categorie").count().collect()

time_df = time.perf_counter() - start
```

### Affichage des temps

```python
print("Temps RDD :", time_rdd)
print("Temps DataFrame :", time_df)
```

Les deux traitements doivent être équivalents et utiliser les mêmes données.

## 5.3. Répétition des mesures

```python
times = []

for i in range(5):
    start = time.perf_counter()

    result.count()

    times.append(time.perf_counter() - start)

print("Mesures :", times)
print("Temps moyen :", sum(times) / len(times))
```

## 5.4. Étude de la persistance

### Mise en cache du DataFrame

```python
df.cache()

df.count()
```

### Première exécution

```python
start = time.perf_counter()

df.groupBy("categorie").count().collect()

print("Temps 1 :", time.perf_counter() - start)
```

### Deuxième exécution

```python
start = time.perf_counter()

df.groupBy("categorie").count().collect()

print("Temps 2 :", time.perf_counter() - start)
```

### Libération du cache

```python
df.unpersist()
```

### Métriques à consulter dans Spark UI

- Duration.
- Input Size.
- Shuffle Read.
- Shuffle Write.
- Memory Bytes Spilled.
- Disk Bytes Spilled.

---

# Partie 6 — Comparaison avec Hadoop MapReduce

## 6.1. Exécution d'une application MapReduce

### Lancement d'un programme Java

```bash
hadoop jar application.jar MainClass \
    /user/<nom>/mr-input \
    /user/<nom>/mr-output
```

Adapter le nom du JAR, la classe principale et les chemins HDFS.

### Consultation des fichiers de sortie

```bash
hdfs dfs -ls /user/<nom>/mr-output
```

### Affichage du résultat

```bash
hdfs dfs -cat /user/<nom>/mr-output/part-r-00000
```

## 6.2. Observation de l'exécution MapReduce

### Interface Web YARN

http://localhost:8088

### Liste des applications YARN

```bash
yarn application -list
```

### Consultation des logs

```bash
yarn logs -applicationId application_ID
```

### Informations sur HDFS

```bash
hdfs dfsadmin -report
```

## 6.3. Comparaison expérimentale

Pour chaque implémentation, relever :

- Temps total d'exécution.
- Nombre de tâches Map.
- Nombre de tâches Reduce.
- Volume de données traitées.
- Volume de données échangées pendant le Shuffle.
- Ressources utilisées.

Distinguer le temps de démarrage des applications du temps consacré au traitement des données.

---

# Partie 7 — Mini-cas : Analyse décisionnelle de données

## 7.1. Chargement des données

```python
df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv("hdfs:///user/<nom>/spark-input/dataset.csv")
```

## 7.2. Exploration et préparation

```python
df.show(10, truncate=False)

df.printSchema()

df.describe().show()

df.count()
```

### Détection des valeurs nulles

```python
from pyspark.sql.functions import col, sum

df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in df.columns
]).show()
```

### Suppression des lignes contenant des valeurs nulles

```python
df_clean = df.dropna()
```

### Suppression des doublons

```python
df_clean = df_clean.dropDuplicates()
```

## 7.3. Calcul des indicateurs

### Regroupement

```python
df.groupBy("categorie").count().show()
```

### Calcul de la somme et de la moyenne

```python
from pyspark.sql.functions import sum, avg, count

df.groupBy("categorie").agg(
    count("*").alias("nombre"),
    sum("montant").alias("total"),
    avg("montant").alias("moyenne")
).show()
```

### Classement par ordre décroissant

```python
df.groupBy("categorie").count() \
    .orderBy(col("count").desc()) \
    .show()
```

## 7.4. Exploitation et sauvegarde des résultats

### Enregistrement dans HDFS

```python
result.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("hdfs:///user/<nom>/spark-results")
```

### Vérification des fichiers générés

```bash
hdfs dfs -ls /user/<nom>/spark-results
```

### Lecture des résultats

```python
result_final = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv("hdfs:///user/<nom>/spark-results")

result_final.show()
```

---

# Commandes récapitulatives

## Commandes HDFS

| Commande | Description |
|---|---|
| `hdfs dfs -ls` | Lister les fichiers |
| `hdfs dfs -mkdir` | Créer un répertoire |
| `hdfs dfs -put` | Transférer un fichier vers HDFS |
| `hdfs dfs -get` | Récupérer un fichier depuis HDFS |
| `hdfs dfs -cat` | Afficher le contenu d'un fichier |
| `hdfs dfs -rm` | Supprimer un fichier |
| `hdfs dfs -du -h` | Afficher la taille des fichiers |

## Commandes YARN

| Commande | Description |
|---|---|
| `yarn node -list` | Lister les nœuds YARN |
| `yarn application -list` | Lister les applications |
| `yarn application -status ID` | Consulter une application |
| `yarn logs -applicationId ID` | Consulter les logs |

## Commandes Docker

| Commande | Description |
|---|---|
| `docker compose ps` | Lister les conteneurs actifs |
| `docker compose ps -a` | Lister tous les conteneurs |
| `docker compose logs NOM` | Consulter les logs |
| `docker compose exec -it NOM bash` | Accéder à un conteneur |
| `docker compose stats` | Observer les ressources utilisées |

---

# Remarques importantes

1. Les chemins HDFS doivent être adaptés à l'arborescence de votre espace de travail.
2. Les opérations RDD et DataFrame sont évaluées paresseusement : une action est nécessaire pour déclencher leur exécution.
3. Les résultats affichés avec `collect()` sont transmis vers le Driver. Cette opération doit être utilisée avec prudence sur de grands volumes.
4. Les temps d'exécution dépendent notamment de la taille des données, du nombre de partitions, des ressources allouées et des opérations effectuées.
5. Le cache ne garantit pas que toutes les données seront conservées en mémoire.
6. Spark UI est accessible pendant l'exécution de l'application. Après son arrêt, l'interface disparaît, sauf configuration d'un History Server.
7. Pour comparer les performances, utiliser les mêmes données, des configurations comparables et plusieurs répétitions.
