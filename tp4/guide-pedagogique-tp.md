# TP4 — Apache Spark : Traitement distribué des données avec RDD et DataFrame

## Objectifs du TP

Ce TP a pour objectif de mettre en pratique les mécanismes de traitement distribué proposés par Apache Spark, tout en permettant de comprendre son architecture et son modèle d'exécution.

![Architecture générale de Spark](images/arch-spark.jpg)

À travers différentes manipulations, l'étudiant sera amené à :

- Découvrir l'environnement d'exécution d'une application Spark dans un cluster Hadoop/YARN.
- Comprendre le rôle des principaux composants de l'architecture Spark : Driver, Executors, Cluster Manager et Tasks.
- Manipuler les RDD (Resilient Distributed Datasets) et comprendre leur fonctionnement.
- Étudier les mécanismes de transformations, d'actions, de partitionnement, de DAG et de Shuffle.
- Manipuler les DataFrames et découvrir les mécanismes d'optimisation de Spark SQL.
- Observer et analyser les plans d'exécution générés par Spark.
- Comparer les approches RDD et DataFrame en matière de programmation et de performances.
- Comparer le modèle d'exécution de Spark avec celui de Hadoop MapReduce.
- Exploiter Spark pour résoudre un problème d'analyse de données à caractère décisionnel.

---

# Partie 1 — Prise en main de l'environnement Spark

## 1.1. Démarrage de l'environnement
- Démarrage du cluster Hadoop.
- Vérification du fonctionnement de HDFS et de YARN.
- Démarrage du conteneur Spark.
- Vérification de la disponibilité de l'environnement PySpark.

## 1.2. Première application Spark
- Création d'une SparkSession.
- Affichage des informations relatives à l'environnement Spark.
- Exécution d'une première opération simple.
- Arrêt de la SparkSession.

## 1.3. Découverte de l'architecture d'exécution
- Identification du Driver et de son rôle.
- Identification des Executors associés à l'application.
- Observation de l'application dans l'interface Web Spark.
- Identification du rôle de YARN dans l'allocation des ressources.
- Observation des ressources allouées à l'application.

![Architecture générale de Spark](images/composants.png)

![Architecture générale de Spark](images/hd-yarn-architecture.png)

**Objectif :** établir le lien entre les composants théoriques de l'architecture Spark et leur matérialisation lors de l'exécution d'une application.

---

# Partie 2 — Traitement distribué avec les RDD : WordCount

## 2.1. Chargement des données depuis HDFS
- Préparation du fichier d'entrée.
- Chargement du fichier dans un RDD à l'aide de `textFile()`.
- Consultation du nombre de partitions du RDD.
![Architecture générale de Spark](images/sparkhadoop.png)
## 2.2. Application du traitement WordCount
- Découpage du texte en mots avec `flatMap()`.
- Association de chaque mot à la valeur 1 avec `map()`.
- Agrégation des occurrences avec `reduceByKey()`.
- Affichage des résultats.

![Architecture générale de Spark](images/word-count-with-3-tasks.png)

## 2.3. Compréhension du modèle de programmation RDD
- Identification des transformations et des actions.
- Étude du mécanisme d'évaluation paresseuse (Lazy Evaluation).
- Observation du déclenchement de l'exécution lors de l'appel d'une action.
- Étude du partitionnement des données.

**Objectif :** comprendre comment Spark manipule et traite les données distribuées à travers l'abstraction RDD.

![Le modèle de programmation de spark RDD](images/spark-rdd.jpg)

---

# Partie 3 — Étude du modèle d'exécution des RDD
![RDD execution](images/execution-rdd.png)
## 3.1. Construction du DAG
- Identification des transformations constituant le traitement WordCount.
- Observation du graphe d'exécution (DAG) dans Spark UI.
- Compréhension du mécanisme de Lineage.

## 3.2. Étude des Stages et des Tasks
- Identification des Stages constituant le traitement.
- Observation des Tasks exécutées dans chaque Stage.
- Mise en relation entre les partitions et les Tasks.
- Analyse de la répartition des tâches entre les Executors.

## 3.3. Étude du Shuffle
- Identification des opérations nécessitant un Shuffle.
- Analyse du rôle de `reduceByKey()`.
- Observation des métriques Shuffle Read et Shuffle Write.
- Différenciation entre Narrow Transformations et Wide Transformations.

## 3.4. Persistance et réutilisation des RDD
- Étude du mécanisme de cache.
- Utilisation de `cache()` et `persist()`.
- Comparaison de plusieurs exécutions d'un même traitement.
- Observation des données persistées dans Spark UI.

**Objectif :** comprendre les mécanismes internes de planification et d'exécution distribuée de Spark, ainsi que leur impact sur les performances.

---

# Partie 4 — Traitement des données avec les DataFrames

## 4.1. Création et chargement des DataFrames
- Création d'un DataFrame à partir de données structurées.
- Chargement de données depuis HDFS.
- Consultation du schéma avec `printSchema()`.
- Affichage et exploration des données.

## 4.2. Manipulation des DataFrames
- Sélection de colonnes avec `select()`.
- Filtrage avec `filter()` ou `where()`.
- Ajout et modification de colonnes avec `withColumn()`.
- Regroupement avec `groupBy()`.
- Agrégation avec `agg()`.

## 4.3. Utilisation de Spark SQL
- Création de vues temporaires avec `createOrReplaceTempView()`.
- Exécution de requêtes SQL avec `spark.sql()`.
- Comparaison entre l'approche DataFrame et l'approche SQL.

## 4.4. Compréhension du mécanisme d'optimisation
- Étude du plan logique et du plan logique optimisé.
- Observation du plan physique avec `explain(True)`.
- Découverte du rôle de Catalyst Optimizer.
- Identification des principales opérations du plan d'exécution.

**Objectif :** comprendre comment Spark SQL analyse et optimise les traitements exprimés à travers les DataFrames et les requêtes SQL.

---

# Partie 5 — Analyse et comparaison des performances : RDD et DataFrame

## 5.1. Implémentation d'un même traitement avec RDD et DataFrame
- Reprise du problème WordCount.
- Implémentation avec l'API RDD.
- Implémentation avec l'API DataFrame.
- Vérification de l'équivalence des résultats.

## 5.2. Mesure des temps d'exécution
- Mesure du temps d'exécution des deux implémentations.
- Répétition des expériences.
- Comparaison des résultats obtenus.
- Étude de l'influence de la taille des données.

## 5.3. Analyse des mécanismes d'optimisation
- Comparaison des plans d'exécution.
- Étude de l'impact de Catalyst.
- Analyse du rôle du partitionnement et du Shuffle.
- Étude de l'impact de la persistance sur les traitements répétés.

## 5.4. Interprétation des résultats
- Identification des différences de performances.
- Explication des résultats à partir des mécanismes internes de Spark.
- Discussion sur les avantages et les limites des deux approches.

**Objectif :** comprendre les différences entre les deux abstractions et analyser l'influence des mécanismes d'optimisation sur les performances.

---

# Partie 6 — Comparaison de Spark avec Hadoop MapReduce

## 6.1. Rappel du traitement MapReduce
- Rappel des étapes Map, Shuffle, Sort et Reduce.
- Identification des principales phases d'exécution.
- Rappel du rôle de HDFS et de YARN.

## 6.2. Comparaison des modèles d'exécution
- Comparaison du modèle MapReduce et du modèle d'exécution Spark.
- Étude de la matérialisation des données intermédiaires.
- Comparaison de la gestion de la mémoire et du disque.
- Étude des mécanismes de parallélisme et de tolérance aux pannes.

## 6.3. Comparaison expérimentale
- Exécution du WordCount avec Hadoop MapReduce.
- Exécution du WordCount avec Spark RDD.
- Exécution du WordCount avec Spark DataFrame.
- Mesure et comparaison des temps d'exécution.
- Analyse des métriques disponibles.

## 6.4. Synthèse comparative
- Identification des facteurs influençant les performances.
- Discussion sur les avantages et les limites de chaque approche.
- Identification des situations dans lesquelles chaque technologie peut être pertinente.

**Objectif :** comprendre les différences fondamentales entre les modèles d'exécution Hadoop MapReduce et Spark, et évaluer expérimentalement leurs performances.

---

# Partie 7 — Mini-cas : Analyse décisionnelle de données

## 7.1. Présentation du problème
- Présentation du contexte métier.
- Description du jeu de données.
- Identification de la problématique décisionnelle.
- Définition des indicateurs à calculer.

## 7.2. Préparation et exploration des données
- Chargement des données depuis HDFS.
- Exploration du jeu de données.
- Identification et traitement des valeurs manquantes ou incohérentes.
- Préparation des données pour l'analyse.

## 7.3. Réalisation des traitements analytiques
- Calcul des indicateurs demandés.
- Regroupement et agrégation des données.
- Analyse selon plusieurs dimensions.
- Classement et identification des tendances.

## 7.4. Exploitation des résultats
- Présentation des résultats obtenus.
- Identification des informations pertinentes pour la prise de décision.
- Interprétation des indicateurs calculés.
- Formulation de recommandations à partir des résultats.

## 7.5. Analyse du traitement
- Justification du choix de l'API utilisée (RDD ou DataFrame).
- Observation du plan d'exécution.
- Analyse des performances.
- Justification des choix de traitement.

**Objectif :** mobiliser les connaissances acquises pour mettre en œuvre une solution d'analyse distribuée et exploiter les résultats dans un contexte d'aide à la décision.

---

# Conclusion générale

À travers ce TP, l'étudiant aura exploré les principales abstractions de traitement proposées par Apache Spark, depuis les RDD jusqu'aux DataFrames, tout en étudiant les mécanismes internes responsables de l'exécution distribuée et de l'optimisation des traitements.

Les différentes expérimentations permettront également de mettre en évidence les différences entre Spark et Hadoop MapReduce, aussi bien au niveau de leur modèle d'exécution que de leurs performances.