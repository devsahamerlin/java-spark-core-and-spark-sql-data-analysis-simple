package com.merlin;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;

public class VenteParVilleEtAnnee {

    public static void main(String[] args) {
        SparkConf conf = new SparkConf().setMaster("local[*]").setAppName("App 2 Ventes par Ville et Année");
        JavaSparkContext sc = new JavaSparkContext(conf);

        try {
            JavaRDD<String> rddLines = sc.textFile("ventes.txt");

            // Mapping pour extraire (ville_annee, prix) à partir de chaque ligne
            // Format: date ville produit prix
            JavaPairRDD<Tuple2<String, Integer>, Double> villeAnneePrix = rddLines.mapToPair(line -> {
                String[] parts = line.split(" ");

                // Extraction de la date et conversion en année
                String dateString = parts[0];
                int annee = extraireAnnee(dateString);

                // Récupérer la ville (2ème élément) et le prix (4ème élément)
                String ville = parts[1];
                Double prix = Double.parseDouble(parts[3]);

                // Retourner un tuple ((ville, année), prix)
                return new Tuple2<>(new Tuple2<>(ville, annee), prix);
            });

            // Calculer la somme des ventes par ville et année
            JavaPairRDD<Tuple2<String, Integer>, Double> ventesTotalesParVilleEtAnnee =
                    villeAnneePrix.reduceByKey((element, accumulator) -> element + accumulator);

            ventesTotalesParVilleEtAnnee.foreach(tuple -> {
                System.out.println("Ville: " + tuple._1._1 + ", Année: " + tuple._1._2 + ", Total: " + tuple._2);
            });

        } finally {
            sc.close();
        }
    }

    private static int extraireAnnee(String dateStr) {
        try {
            SimpleDateFormat formatter;
            if (dateStr.contains("-")) {
                formatter = new SimpleDateFormat("yyyy-MM-dd");
            } else if (dateStr.contains("/")) {
                formatter = new SimpleDateFormat("dd/MM/yyyy");
            } else {
                formatter = new SimpleDateFormat("yyyyMMdd");
            }

            Date date = formatter.parse(dateStr);
            SimpleDateFormat yearFormat = new SimpleDateFormat("yyyy");
            return Integer.parseInt(yearFormat.format(date));
        } catch (ParseException e) {
            System.err.println("Erreur de parsing de la date: " + dateStr);
            return 0;
        }
    }
}