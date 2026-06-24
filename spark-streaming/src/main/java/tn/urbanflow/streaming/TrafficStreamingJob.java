package tn.urbanflow.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

/**
 * Reads traffic events from Kafka and computes near real-time road KPIs.
 *
 * Args:
 *   0: bootstrap servers, e.g. kafka:29092
 *   1: topic, e.g. traffic-events
 */
public class TrafficStreamingJob {
    public static void main(String[] args) throws Exception {
        String bootstrapServers = args.length > 0 ? args[0] : "kafka:29092";
        String topic = args.length > 1 ? args[1] : "traffic-events";

        SparkSession spark = SparkSession.builder()
                .appName("UrbanFlow-TrafficStreamingJob")
                .getOrCreate();

        StructType eventSchema = new StructType()
                .add("event_id", DataTypes.StringType)
                .add("vehicle_id", DataTypes.StringType)
                .add("timestamp", DataTypes.StringType)
                .add("city", DataTypes.StringType)
                .add("road_id", DataTypes.StringType)
                .add("speed", DataTypes.DoubleType)
                .add("vehicle_type", DataTypes.StringType)
                .add("latitude", DataTypes.DoubleType)
                .add("longitude", DataTypes.DoubleType);

        Dataset<Row> kafkaEvents = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrapServers)
                .option("subscribe", topic)
                .option("startingOffsets", "latest")
                .load();

        Dataset<Row> parsedEvents = kafkaEvents
                .selectExpr("CAST(value AS STRING) AS json")
                .select(from_json(col("json"), eventSchema).alias("event"))
                .select("event.*")
                .withColumn("event_time", to_timestamp(col("timestamp")))
                .filter(col("event_time").isNotNull())
                .filter(col("road_id").isNotNull())
                .filter(col("speed").isNotNull());

        Dataset<Row> windowedKpis = parsedEvents
                .withWatermark("event_time", "2 minutes")
                .groupBy(
                        window(col("event_time"), "1 minute"),
                        col("city"),
                        col("road_id")
                )
                .agg(
                        count(lit(1)).alias("traffic_volume"),
                        round(avg(col("speed")), 2).alias("avg_speed")
                )
                .withColumn("severity", when(col("avg_speed").lt(20), "HIGH")
                        .when(col("avg_speed").lt(35), "MEDIUM")
                        .otherwise("LOW"));

        StreamingQuery query = windowedKpis.writeStream()
                .format("console")
                .outputMode("update")
                .option("truncate", false)
                .start();

        query.awaitTermination();
    }
}
