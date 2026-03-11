package com.merlin;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Arrays;

public class WordsCount {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf().setMaster("local[*]").setAppName("App 1 Spark");
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<String> rddLines=sc.textFile("words.txt");

        System.out.println("Number of words in lines : " + rddLines.count());

        //Transformation

        JavaRDD<String> rddWords = rddLines.flatMap(line -> Arrays.asList(line.split(" ")).iterator());
        // Pour chaque mot, on lui donne la valeure 1, et apres on va groupé le resultats pour chaque mot
        JavaPairRDD<String, Integer> wordsPairRDD = rddWords.mapToPair(word -> new Tuple2<>(word, 1));
        JavaPairRDD<String, Integer> rddWordsCount = wordsPairRDD.reduceByKey(((element, accumulator) -> element + accumulator));

        //Applique une action
        rddWordsCount.foreach(word -> System.out.println(word._1() + " " + word._2()));
    }
}
