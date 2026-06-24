package tn.urbanflow.batch;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.*;

/**
 * Computes vehicle type distribution by city and road.
 * Args: <inputPath> <outputPath>
 */
public class VehicleTypeDistributionJob {
    public static void main(String[] args) {
        if (args.length < 2) {
            throw new IllegalArgumentException("Usage: VehicleTypeDistributionJob <inputPath> <outputPath>");
        }

        SparkSession spark = SparkSession.builder()
                .appName("UrbanFlow-VehicleTypeDistributionJob")
                .getOrCreate();

        Dataset<Row> events = spark.read().json(args[0])
                .filter(col("city").isNotNull())
                .filter(col("road_id").isNotNull())
                .filter(col("vehicle_type").isNotNull());

        Dataset<Row> distribution = events
                .groupBy(col("city"), col("road_id"), col("vehicle_type"))
                .agg(count(lit(1)).alias("vehicle_count"))
                .orderBy(col("city"), col("road_id"), desc("vehicle_count"));

        distribution.coalesce(1)
                .write()
                .mode("overwrite")
                .option("header", "true")
                .csv(args[1]);

        spark.stop();
    }
}
