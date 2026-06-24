package tn.urbanflow.mapreduce;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Emits key = city|road_id|vehicle_type and value = 1 from a JSON line event.
 * This intentionally keeps parsing simple to avoid external JSON dependencies.
 */
public class VehicleCountMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    private static final IntWritable ONE = new IntWritable(1);
    private final Text outputKey = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();
        String city = extract(line, "city");
        String road = extract(line, "road_id");
        String vehicleType = extract(line, "vehicle_type");

        if (!city.isEmpty() && !road.isEmpty() && !vehicleType.isEmpty()) {
            outputKey.set(city + "|" + road + "|" + vehicleType);
            context.write(outputKey, ONE);
        }
    }

    private String extract(String jsonLine, String field) {
        String pattern = "\"" + field + "\":\"";
        int start = jsonLine.indexOf(pattern);
        if (start < 0) {
            pattern = "\"" + field + "\": \"";
            start = jsonLine.indexOf(pattern);
        }
        if (start < 0) {
            return "";
        }
        start += pattern.length();
        int end = jsonLine.indexOf('"', start);
        return end > start ? jsonLine.substring(start, end) : "";
    }
}
