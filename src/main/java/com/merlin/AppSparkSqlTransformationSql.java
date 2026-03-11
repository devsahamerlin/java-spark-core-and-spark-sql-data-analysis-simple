package com.merlin;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.col;

public class AppSparkSqlTransformationSql {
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

        dataframeVentes.createOrReplaceTempView("ventes");

        System.out.println("******** Moyenne des ventes par ville ************");
        sparkSession.sql("select ville, avg(prix) from ventes group by ville").show();

        System.out.println("******** Trier les ventes par ville ************");
        sparkSession.sql("select * from ventes order by ville DESC").show();

        System.out.println("******** Afficher juste les ventes Casablanca ************");
        sparkSession.sql("select * from ventes WHERE ville='Casablanca'").show();
    }
}
