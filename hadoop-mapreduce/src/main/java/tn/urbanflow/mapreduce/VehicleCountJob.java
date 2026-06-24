package tn.urbanflow.mapreduce;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class VehicleCountJob {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            throw new IllegalArgumentException("Usage: VehicleCountJob <inputPath> <outputPath>");
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "UrbanFlow Vehicle Count");
        job.setJarByClass(VehicleCountJob.class);

        job.setMapperClass(VehicleCountMapper.class);
        job.setCombinerClass(VehicleCountReducer.class);
        job.setReducerClass(VehicleCountReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
