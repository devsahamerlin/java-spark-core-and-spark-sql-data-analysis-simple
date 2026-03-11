package com.merlin;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.col;

public class AppSparkSql {
    public static void main(String[] args) {
        SparkSession sparkSession = SparkSession.builder()
                .appName("Spark SQL 1")
                .master("local[*]")
                .getOrCreate();

        // Un Dataframe est un Dataset de Row
        Dataset<Row> dataframeVentes = sparkSession
                .read()
                .option("multiline", true)
                .json("ventes.json");

        dataframeVentes.printSchema();
        dataframeVentes.show();

        System.out.println("******** Moyenne des ventes par ville ************");
        dataframeVentes.groupBy("ville").avg("prix").show();

        System.out.println("******** Trier les ventes par ville ************");
        dataframeVentes.select(col("id"), col("produit"),col("prix"), col("ville")).orderBy(col("ville").desc()).show();

        System.out.println("******** Afficher juste les ventes Casablanca ************");
//        dataframeVentes.where("ville='Casablanca'").show();
        dataframeVentes.where(col("ville").equalTo("Casablanca")).show();
    }
}
