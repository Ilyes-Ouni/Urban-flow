package tn.urbanflow.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

/**
 * Emits JSON congestion alerts when speed goes below a threshold.
 *
 * Args:
 *   0: bootstrap servers
 *   1: topic
 *   2: output path
 *   3: checkpoint path
 */
public class CongestionAlertJob {
    public static void main(String[] args) throws Exception {
        String bootstrapServers = args.length > 0 ? args[0] : "kafka:29092";
        String topic = args.length > 1 ? args[1] : "traffic-events";
        String outputPath = args.length > 2 ? args[2] : "/opt/spark-data/alerts/congestion";
        String checkpointPath = args.length > 3 ? args[3] : "/opt/spark-data/checkpoints/congestion-alerts";

        SparkSession spark = SparkSession.builder()
                .appName("UrbanFlow-CongestionAlertJob")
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

        Dataset<Row> alerts = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrapServers)
                .option("subscribe", topic)
                .option("startingOffsets", "latest")
                .load()
                .selectExpr("CAST(value AS STRING) AS json")
                .select(from_json(col("json"), eventSchema).alias("event"))
                .select("event.*")
                .withColumn("event_time", to_timestamp(col("timestamp")))
                .filter(col("speed").lt(25.0))
                .withColumn("alert_type", lit("CONGESTION"))
                .withColumn("severity", when(col("speed").lt(12), "HIGH")
                        .when(col("speed").lt(20), "MEDIUM")
                        .otherwise("LOW"))
                .select("event_id", "event_time", "city", "road_id", "speed", "vehicle_type", "alert_type", "severity");

        StreamingQuery query = alerts.writeStream()
                .format("json")
                .outputMode("append")
                .option("path", outputPath)
                .option("checkpointLocation", checkpointPath)
                .start();

        query.awaitTermination();
    }
}
