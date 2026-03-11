package com.merlin;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.util.Arrays;
import java.util.List;

public class Note {
    public static void main(String[] args) {
        // local[10] : le nombre de thread specific
        // local[*] : le nombre de thread aleatoire
        SparkConf conf = new SparkConf().setMaster("local[*]").setAppName("App 1 Spark");
        JavaSparkContext sc = new JavaSparkContext(conf);
        List<Double> notes = Arrays.asList(12.0,15.5,18.0,9.5,12.0);

        JavaRDD<Double> rddNotes = sc.parallelize(notes);

        //Transformation 1
        JavaRDD<Double> rddNotes1 = rddNotes.map(note -> note+1);

        //Transformation 2
        JavaRDD<Double> rddNotesDix = rddNotes1.filter(note -> note >= 10.0);

        //Applique une action
        rddNotesDix.collect().forEach(System.out::println);

        sc.close();
    }
}
