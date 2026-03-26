import java.io.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class GenderRatingJob {

    // Mapper cho ratings_1.txt và ratings_2.txt
    // Emit: userID → "Rating:movieID:rating"
    public static class RatingMapper
            extends Mapper<Object, Text, Text, Text> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;
            String[] parts = line.split(",");
            if (parts.length < 3) return;
            try {
                String userId  = parts[0].trim();
                String movieId = parts[1].trim();
                String rating  = parts[2].trim();
                context.write(new Text(userId),
                    new Text("Rating:" + movieId + ":" + rating));
            } catch (Exception e) {}
        }
    }

    // Mapper cho users.txt
    // Emit: userID → "Gender:M" hoặc "Gender:F"
    public static class UserMapper
            extends Mapper<Object, Text, Text, Text> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;
            String[] parts = line.split(",");
            if (parts.length < 2) return;
            String userId = parts[0].trim();
            String gender = parts[1].trim();
            context.write(new Text(userId),
                new Text("Gender:" + gender));
        }
    }

    // Mapper cho movies.txt
    // Emit: movieID → "Movie:title"
    public static class MovieMapper
            extends Mapper<Object, Text, Text, Text> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;
            String[] parts = line.split(",", 3);
            if (parts.length < 2) return;
            String movieId = parts[0].trim();
            String title   = parts[1].trim();
            context.write(new Text(movieId),
                new Text("Movie:" + title));
        }
    }

    // Reducer Job 1: join userID → gender + ratings
    // Emit: movieID → "M:rating" hoặc "F:rating"
    public static class JoinReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            String gender = "";
            java.util.List<String> ratings = new java.util.ArrayList<>();

            for (Text val : values) {
                String v = val.toString();
                if (v.startsWith("Gender:")) {
                    gender = v.replace("Gender:", "");
                } else if (v.startsWith("Rating:")) {
                    ratings.add(v.replace("Rating:", ""));
                }
            }

            if (gender.isEmpty() || ratings.isEmpty()) return;

            for (String r : ratings) {
                // r = "movieId:rating"
                String[] parts = r.split(":");
                if (parts.length < 2) continue;
                String movieId = parts[0];
                String rating  = parts[1];
                context.write(new Text(movieId),
                    new Text(gender + ":" + rating));
            }
        }
    }

    // Mapper Job 2: đọc output Job 1 + movies.txt
    // Emit: movieID → "M:rating" hoặc "F:rating" hoặc "Movie:title"
    public static class PassRatingMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;
            String[] parts = line.split("\t");
            if (parts.length < 2) return;
            context.write(new Text(parts[0].trim()),
                new Text(parts[1].trim()));
        }
    }

    // Reducer Job 2: tính avg rating theo giới tính cho từng phim
    public static class GenderAvgReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            String title   = "";
            double maleSum = 0, femaleSum = 0;
            int    maleCount = 0, femaleCount = 0;

            for (Text val : values) {
                String v = val.toString();
                if (v.startsWith("Movie:")) {
                    title = v.replace("Movie:", "");
                } else if (v.startsWith("M:")) {
                    maleSum += Double.parseDouble(v.replace("M:", ""));
                    maleCount++;
                } else if (v.startsWith("F:")) {
                    femaleSum += Double.parseDouble(v.replace("F:", ""));
                    femaleCount++;
                }
            }

            if (title.isEmpty()) return;
            if (maleCount == 0 && femaleCount == 0) return;

            double maleAvg   = maleCount   > 0 ? maleSum   / maleCount   : 0;
            double femaleAvg = femaleCount  > 0 ? femaleSum / femaleCount : 0;

            context.write(new Text(title), new Text(String.format(
                "Male: %.2f, Female: %.2f", maleAvg, femaleAvg)));
        }
    }

    public static void main(String[] args) throws Exception {
        // args[0] = ratings_1.txt
        // args[1] = ratings_2.txt
        // args[2] = users.txt
        // args[3] = movies.txt
        // args[4] = output

        // ── Job 1: join userID → gender + ratings ──
        Configuration conf1 = new Configuration();
        Job job1 = Job.getInstance(conf1, "Gender Rating Job 1");
        job1.setJarByClass(GenderRatingJob.class);
        job1.setReducerClass(JoinReducer.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(Text.class);

        MultipleInputs.addInputPath(job1,
            new Path(args[0]), TextInputFormat.class, RatingMapper.class);
        MultipleInputs.addInputPath(job1,
            new Path(args[1]), TextInputFormat.class, RatingMapper.class);
        MultipleInputs.addInputPath(job1,
            new Path(args[2]), TextInputFormat.class, UserMapper.class);

        Path tempOutput = new Path("/bai3_temp");
        FileOutputFormat.setOutputPath(job1, tempOutput);
        job1.waitForCompletion(true);

        // ── Job 2: join movieID → title + gender ratings ──
        Configuration conf2 = new Configuration();
        Job job2 = Job.getInstance(conf2, "Gender Rating Job 2");
        job2.setJarByClass(GenderRatingJob.class);
        job2.setReducerClass(GenderAvgReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);

        MultipleInputs.addInputPath(job2,
            tempOutput, TextInputFormat.class, PassRatingMapper.class);
        MultipleInputs.addInputPath(job2,
            new Path(args[3]), TextInputFormat.class, MovieMapper.class);

        FileOutputFormat.setOutputPath(job2, new Path(args[4]));

        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}