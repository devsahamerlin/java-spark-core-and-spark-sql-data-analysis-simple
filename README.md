# Traitement parallèle et distribué avec Spark et Spark SQL

Explorer l'utilisation d'Apache Spark (Core et SQL) pour le traitement distribué de données. Il contient plusieurs exemples allant du comptage de mots à l'analyse de données structurées via des DataFrames et du SQL.

## Architecture et Écosystème
![architecture-spark.png](images/architecture-spark.png)
![ecosysteme-spark.png](images/ecosysteme-spark.png)

## Contenu

Le code contient les classes suivantes dans le package `com.merlin` :

### Spark Core (RDD)
*   **`WordsCount.java`** : Exemple classique de comptage de mots dans un texte.
*   **`VenteParVille.java`** : Calcul du total des ventes par ville.
*   **`VenteParVilleEtAnnee.java`** : Calcul du total des ventes groupées par ville et par année.

### Spark SQL (DataFrames & SQL)
*   **`AppSparkSql.java`** : Introduction à Spark SQL.
*   **`AppSparkSqlTransformationSql.java`** : Transformations SQL basiques.
*   **`IncidentAnalyzerDataframe.java`** : Analyse d'un fichier CSV d'incidents en utilisant l'API DataFrame.
*   **`IncidentAnalyzerTransformationSql.java`** : Analyse d'un fichier CSV d'incidents en utilisant des requêtes SQL.

---

# Incidents Analysis

## 1. Afficher le nombre d’incidents par service. (API DATAFRAME)
![1.png](images/1.png)

## 1. Afficher le nombre d’incidents par service. (SQL)


![1.1.png](images/1.1.png)

## 2. Afficher les deux années où il a y avait plus d’incidents. (API DATAFRAME)
![2.png](images/2.png)

### 2. Afficher les deux années où il a y avait plus d’incidents. (SQL)
![2.2.png](images/2.2.png)


---

# Déploiement Cluster

## Commandes Docker

```shell
sudo docker cp target/java-spark-core-spark-sql-1.0-SNAPSHOT.jar spark-master:/opt/bitnami/spark
sudo docker cp target/java-spark-core-spark-sql-1.0-SNAPSHOT.jar spark-worker-1:/opt/bitnami/spark
# dans le shell docker spart-master

spark-submit --master spark://spart-master:7077 --deploy-mode cluster java-spark-core-spark-sql-1.0-SNAPSHOT.jar

# Acceder a Spark Master avec localhost:8080
```

## Scalabilité avec HDFS

Pour gérer la scalabilité et permettre au Master et aux Workers d'utiliser le même JAR, on peut le stocker dans HDFS. Spark et Hadoop doivent être sur le même réseau.

```shell
# On copie l'application vers HDFS
sudo docker cp target/java-spark-core-spark-sql-1.0-SNAPSHOT.jar namenode-1:/opt/hadoop
# dans le shell docker hadoop hdfs
ls 

# On le stocke dans HDFS
hdfs dfs -mkdir /app
hdfs dfs -put java-spark-core-spark-sql-1.0-SNAPSHOT.jar /app

# On reviens sur spark-master et on execute (regarde la shemin he DFS dans le fichier config de hadoop)
spark-submit --master spark://spart-master:7077 --deploy-mode cluster hdfs://namenode:8020/app/java-spark-core-spark-sql-1.0-SNAPSHOT.jar
#spark-submit --master spark://spark-worker-1:7077 --deploy-mode cluster hdfs://namenode:8020/app/java-spark-core-spark-sql-1.0-SNAPSHOT.jar
#spark-submit --master spark://spark-worker-2:7077 --deploy-mode cluster hdfs://namenode:8020/java-spark-core-spark-sql-1.0-SNAPSHOT.jar
```
