package tn.urbanflow.batch;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

/**
 * Computes daily road-level traffic KPIs from raw JSON traffic events.
 *
 * Args:
 *   0: input path  e.g. /opt/spark-data/raw/traffic_events
 *   1: output path e.g. /opt/spark-data/processed/batch_kpis
 */
public class DailyTrafficKpiJob {

    private static final double CONGESTION_SPEED_THRESHOLD = 25.0;

    public static void main(String[] args) {
        if (args.length < 2) {
            throw new IllegalArgumentException("Usage: DailyTrafficKpiJob <inputPath> <outputPath>");
        }

        SparkSession spark = SparkSession.builder()
                .appName("UrbanFlow-DailyTrafficKpiJob")
                .getOrCreate();

        StructType schema = new StructType()
                .add("event_id", DataTypes.StringType)
                .add("vehicle_id", DataTypes.StringType)
                .add("timestamp", DataTypes.StringType)
                .add("city", DataTypes.StringType)
                .add("road_id", DataTypes.StringType)
                .add("speed", DataTypes.DoubleType)
                .add("vehicle_type", DataTypes.StringType)
                .add("latitude", DataTypes.DoubleType)
                .add("longitude", DataTypes.DoubleType);

        Dataset<Row> rawEvents = spark.read()
                .schema(schema)
                .json(args[0]);

        Dataset<Row> cleanEvents = rawEvents
                .filter(col("road_id").isNotNull())
                .filter(col("speed").isNotNull())
                .filter(col("speed").gt(0))
                .withColumn("event_time", to_timestamp(col("timestamp")))
                .withColumn("event_date", to_date(col("event_time")))
                .withColumn("hour", hour(col("event_time")))
                .withColumn("is_congested", when(col("speed").lt(CONGESTION_SPEED_THRESHOLD), 1).otherwise(0));

        Dataset<Row> roadKpis = cleanEvents
                .groupBy(col("event_date"), col("city"), col("road_id"), col("hour"))
                .agg(
                        count(lit(1)).alias("traffic_volume"),
                        round(avg(col("speed")), 2).alias("avg_speed"),
                        round(min(col("speed")), 2).alias("min_speed"),
                        round(max(col("speed")), 2).alias("max_speed"),
                        sum(col("is_congested")).alias("congested_events")
                )
                .withColumn("congestion_ratio", round(col("congested_events").divide(col("traffic_volume")), 4))
                .withColumn("severity", when(col("congestion_ratio").geq(0.60), "HIGH")
                        .when(col("congestion_ratio").geq(0.30), "MEDIUM")
                        .otherwise("LOW"));

        roadKpis.coalesce(1)
                .write()
                .mode("overwrite")
                .option("header", "true")
                .csv(args[1] + "/csv");

        roadKpis.write()
                .mode("overwrite")
                .parquet(args[1] + "/parquet");

        spark.stop();
    }
}
