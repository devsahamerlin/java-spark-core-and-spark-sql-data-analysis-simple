# Spark SQL

# JDK 1.8

## 1. Afficher le nombre d’incidents par service. (API DATAFRAME)
```shell
package com.merlin;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.*;


public class IncidentAnalyzerDataframe {

    public static void main(String[] args) {
        SparkSession sparkSession = SparkSession.builder()
                .appName("Analyse des Incidents")
                .master("local[*]")
                .getOrCreate();

        sparkSession.sparkContext().setLogLevel("ERROR");

        try {
            Dataset<Row> incidentsDF = sparkSession.read()
                    .option("header", "true")  // Le fichier a une ligne d'en-tête
                    .option("delimiter", ",")  // Les données sont séparées par des virgules
                    .csv("incidents.csv");

            System.out.println("Structure du schéma des incidents:");
            incidentsDF.printSchema();

            System.out.println("\nAperçu des données d'incidents:");
            incidentsDF.show(5); // Only Show top 5 raw

            System.out.println("\n======== NOMBRE D'INCIDENTS PAR SERVICE (API DataFrame) ========");
            Dataset<Row> incidentsByServiceDF = incidentsDF
                    .groupBy("service")
                    .agg(count("*").as("nombre_incidents"))
                    .orderBy(desc("nombre_incidents"));

            incidentsByServiceDF.show();

        } catch (Exception e) {
            System.err.println("Erreur lors du traitement des données: " + e.getMessage());
        } finally {
            sparkSession.stop();
        }
    }
}
```
![1.png](images/1.png)

## 1. Afficher le nombre d’incidents par service. (SQL)
```shell
package com.merlin;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;


public class IncidentAnalyzerTransformationSql {

    public static void main(String[] args) {
        SparkSession sparkSession = SparkSession.builder()
                .appName("Analyse des Incidents")
                .master("local[*]")
                .getOrCreate();

        sparkSession.sparkContext().setLogLevel("ERROR");

        try {
            Dataset<Row> incidentsDF = sparkSession.read()
                    .option("header", "true")  // Le fichier a une ligne d'en-tête
                    .option("delimiter", ",")  // Les données sont séparées par des virgules
                    .csv("incidents.csv");

            System.out.println("Structure du schéma des incidents:");
            incidentsDF.printSchema();

            System.out.println("\nAperçu des données d'incidents:");
            incidentsDF.show(5); // Only Show top 5 raw

            incidentsDF.createOrReplaceTempView("incidents");

            System.out.println("\n======== NOMBRE D'INCIDENTS PAR SERVICE (SQL) ========");
            Dataset<Row> incidentsByServiceSQL = sparkSession.sql(
                    "SELECT service, COUNT(*) AS nombre_incidents " +
                            "FROM incidents " +
                            "GROUP BY service " +
                            "ORDER BY nombre_incidents DESC");

            incidentsByServiceSQL.show();

        } catch (Exception e) {
            System.err.println("Erreur lors du traitement des données: " + e.getMessage());
            e.printStackTrace();
        } finally {
            sparkSession.stop();
        }
    }
}
```
![1.1.png](images/1.1.png)

## 2. Afficher les deux années où il a y avait plus d’incidents. (API DATAFRAME)
```shell
 System.out.println("\n======== LES DEUX ANNÉES AVEC LE PLUS D'INCIDENTS (API DataFrame) ========");
            Dataset<Row> incidentsByYearDF = incidentsDF
                    .withColumn("annee", substring(col("date"), 0, 4))
                    .groupBy("annee")
                    .agg(count("*").as("nombre_incidents"))
                    .orderBy(desc("nombre_incidents"))
                    .limit(2);

            incidentsByYearDF.show();

```
![2.png](images/2.png)

### 2. Afficher les deux années où il a y avait plus d’incidents. (SQL)
```shell
 System.out.println("\n======== LES DEUX ANNÉES AVEC LE PLUS D'INCIDENTS (API DataFrame) ========");
            Dataset<Row> incidentsByYearDF = incidentsDF
                    .withColumn("annee", substring(col("date"), 0, 4))
                    .groupBy("annee")
                    .agg(count("*").as("nombre_incidents"))
                    .orderBy(desc("nombre_incidents"))
                    .limit(2);

            incidentsByYearDF.show();
```
![2.2.png](images/2.2.png)



