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

            System.out.println("\n======== LES DEUX ANNÉES AVEC LE PLUS D'INCIDENTS (API DataFrame) ========");
            Dataset<Row> incidentsByYearDF = incidentsDF
                    .withColumn("annee", substring(col("date"), 0, 4))
                    .groupBy("annee")
                    .agg(count("*").as("nombre_incidents"))
                    .orderBy(desc("nombre_incidents"))
                    .limit(2);

            incidentsByYearDF.show();

        } catch (Exception e) {
            System.err.println("Erreur lors du traitement des données: " + e.getMessage());
        } finally {
            sparkSession.stop();
        }
    }
}