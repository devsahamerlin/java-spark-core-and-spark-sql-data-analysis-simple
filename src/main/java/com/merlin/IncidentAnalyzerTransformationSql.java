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

            System.out.println("\n======== LES DEUX ANNÉES AVEC LE PLUS D'INCIDENTS (SQL) ========");
            Dataset<Row> incidentsByYearSQL = sparkSession.sql(
                    "SELECT SUBSTRING(date, 0, 4) AS annee, COUNT(*) AS nombre_incidents " +
                            "FROM incidents " +
                            "GROUP BY annee " +
                            "ORDER BY nombre_incidents DESC " +
                            "LIMIT 2");

            incidentsByYearSQL.show();

        } catch (Exception e) {
            System.err.println("Erreur lors du traitement des données: " + e.getMessage());
            e.printStackTrace();
        } finally {
            sparkSession.stop();
        }
    }
}