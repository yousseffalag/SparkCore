package org.example;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Comparator;
import java.util.List;

public class Main {
    public static void main(String[] args) {

        // Exercice 1
        SparkConf conf = new SparkConf().setMaster("local[*]").setAppName("App1");
        JavaSparkContext sc = new JavaSparkContext(conf);
        JavaRDD<String> rddVentes = sc.textFile("ventes.txt");
        JavaPairRDD<String,Double> pairRddVentes = rddVentes.mapToPair( vente ->{
           String splits[] = vente.split(" ");
           return new Tuple2<>(splits[1], Double.parseDouble(splits[3]));
        });

        JavaPairRDD<String, Double> totalParVilles = pairRddVentes.reduceByKey((v1,v2) -> v1 + v2);

        totalParVilles.collect().forEach(System.out::println);


        // Exercice 2

        // 1. Lecture
        JavaRDD<String> logs = sc.textFile("access.log");

        // 2. Extraction
        JavaRDD<String[]> parsedLogs = logs.map(line -> {
            try {
                String[] parts = line.split("\"");

                String before = parts[0];
                String request = parts[1];
                String after = parts[2];

                String ip = before.split(" ")[0];
                String date = before.split("\\[")[1].split("]")[0];

                String[] reqParts = request.split(" ");
                String method = reqParts[0];
                String url = reqParts[1];

                String[] afterParts = after.trim().split(" ");
                String code = afterParts[0];
                String size = afterParts[1];

                return new String[]{ip, date, method, url, code, size};

            } catch (Exception e) {
                return null;
            }
        }).filter(x -> x != null);

        // 3. Statistiques de base

            // Nombre total de requêtes
        long totalRequests = parsedLogs.count();
        System.out.println("Total requests: " + totalRequests);

            // Nombre d’erreurs (code ≥ 400)
        long totalErrors = parsedLogs
                .filter(x -> Integer.parseInt(x[4]) >= 400)
                .count();

        System.out.println("Total errors: " + totalErrors);

            // Pourcentage d’erreurs
        double errorRate = (totalErrors * 100.0) / totalRequests;
        System.out.println("Error rate: " + errorRate + "%");


        // 5. Top 5 IP
        JavaPairRDD<String, Integer> ipCounts = parsedLogs
                .mapToPair(x -> new Tuple2<>(x[0], 1))
                .reduceByKey(Integer::sum);

        Comparator<Tuple2<String, Integer>> tupleComparator = new Comparator<Tuple2<String, Integer>>() {
            @Override
            public int compare(Tuple2<String, Integer> a, Tuple2<String, Integer> b) {
                return b._2.compareTo(a._2);
            }
        };

        List<Tuple2<String, Integer>> topIPs = ipCounts.takeOrdered(5, tupleComparator);

        System.out.println("Top 5 IPs:");
        topIPs.forEach(System.out::println);

        // 6. Top 5 ressources
        JavaPairRDD<String, Integer> resourceCounts = parsedLogs
                .mapToPair(x -> new Tuple2<>(x[3], 1))
                .reduceByKey(Integer::sum);

        List<Tuple2<String, Integer>> topResources = resourceCounts.takeOrdered(5, tupleComparator);

        System.out.println("Top 5 resources:");
        topResources.forEach(System.out::println);

        // 7. Répartition des codes HTTP
        JavaPairRDD<String, Integer> codeCounts = parsedLogs
                .mapToPair(x -> new Tuple2<>(x[4], 1))
                .reduceByKey(Integer::sum);

        System.out.println("HTTP code distribution:");
        codeCounts.collect().forEach(System.out::println);


    }
}