# Scripts Python — TP Apache Spark

Ce dossier contient 18 exemples autonomes correspondant aux manipulations du support technique.

## Exécution

Depuis le conteneur Spark :

```bash
spark-submit /opt/spark-apps/03_wordcount_rdd.py
```

Si le mode YARN n'est pas défini dans la configuration Spark :

```bash
spark-submit --master yarn /opt/spark-apps/03_wordcount_rdd.py
```

ou bien 
```bash
spark-submit   --master yarn   --deploy-mode client   --conf spark.executor.instances=2   --conf spark.executor.cores=1   --conf spark.driver.host=spark   --conf spark.driver.bindAddress=0.0.0.0   /opt/spark-apps/03_wordcount_rdd.py
```

Les chemins HDFS et les noms de colonnes sont des exemples à adapter au TP.

Chaque script conserve l'application active après les traitements afin de permettre la consultation de Spark UI. Arrêter le script avec `Ctrl+C`.

## Remarques

- L'interface Spark UI est généralement accessible sur `http://localhost:4040` si le port est publié et si le Driver est joignable depuis l'hôte.
- En mode YARN `client`, le Driver reste dans le conteneur qui lance `spark-submit`.
- Un seul script à la fois est conseillé si tous utilisent le port 4040.
- Les fichiers CSV d'entrée doivent exister dans les chemins HDFS indiqués.
