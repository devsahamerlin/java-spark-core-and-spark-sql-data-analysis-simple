package com.merlin;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

public class VenteParVille {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf().setMaster("local[*]").setAppName("App 1 Ventes par Ville");
        JavaSparkContext sc = new JavaSparkContext(conf);

        try {
            JavaRDD<String> rddLines = sc.textFile("ventes.txt");

            // Mapping pour extraire (ville, prix) à partir de chaque ligne
            // Format: date ville produit prix
            JavaPairRDD<String, Double> villesPrix = rddLines.mapToPair(line -> {
                String[] parts = line.split(" ");
                // Récupérer la ville (2ème élément) et le prix (4ème élément)
                String ville = parts[1];
                Double prix = Double.parseDouble(parts[3]);
                return new Tuple2<>(ville, prix);
            });

            // Calculer la somme des ventes par ville
            JavaPairRDD<String, Double> ventesTotalesParVille =
                    villesPrix.reduceByKey((element, accumulator) -> element + accumulator);

            // Applique Action
            ventesTotalesParVille.foreach(vente -> {
                System.out.println(vente._1 + ": " + vente._2);
            });

        } finally {
            sc.close();
        }
    }
}
