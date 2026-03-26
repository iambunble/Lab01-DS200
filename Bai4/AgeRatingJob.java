import java.io.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class AgeRatingJob {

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
    // Emit: userID → "Age:xx"
    public static class UserMapper
            extends Mapper<Object, Text, Text, Text> {

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;
            // Định dạng: UserID, Gender, Age, Occupation, Zip-code
            String[] parts = line.split(",");
            if (parts.length < 3) return;
            String userId = parts[0].trim();
            String age    = parts[2].trim();
            context.write(new Text(userId),
                new Text("Age:" + age));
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

    // Helper: phân nhóm tuổi
    private static String getAgeGroup(int age) {
        if (age <= 18)  return "0-18";
        if (age <= 35)  return "18-35";
        if (age <= 50)  return "35-50";
        return "50+";
    }

    // Reducer Job 1: join userID → ageGroup + ratings
    // Emit: movieID → "ageGroup:rating"
    public static class JoinReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            String ageGroup = "";
            java.util.List<String> ratings = new java.util.ArrayList<>();

            for (Text val : values) {
                String v = val.toString();
                if (v.startsWith("Age:")) {
                    try {
                        int age = Integer.parseInt(v.replace("Age:", ""));
                        ageGroup = getAgeGroup(age);
                    } catch (Exception e) {}
                } else if (v.startsWith("Rating:")) {
                    ratings.add(v.replace("Rating:", ""));
                }
            }

            if (ageGroup.isEmpty() || ratings.isEmpty()) return;

            for (String r : ratings) {
                String[] parts = r.split(":");
                if (parts.length < 2) continue;
                String movieId = parts[0];
                String rating  = parts[1];
                context.write(new Text(movieId),
                    new Text(ageGroup + ":" + rating));
            }
        }
    }

    // Mapper Job 2: đọc output Job 1
    public static class PassMapper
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

    // Reducer Job 2: tính avg rating theo nhóm tuổi cho từng phim
    public static class AgeAvgReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            String title = "";
            double sum0_18 = 0, sum18_35 = 0, sum35_50 = 0, sum50p = 0;
            int    cnt0_18 = 0, cnt18_35 = 0, cnt35_50 = 0, cnt50p = 0;

            for (Text val : values) {
                String v = val.toString();
                if (v.startsWith("Movie:")) {
                    title = v.replace("Movie:", "");
                } else if (v.startsWith("0-18:")) {
                    sum0_18 += Double.parseDouble(v.replace("0-18:", ""));
                    cnt0_18++;
                } else if (v.startsWith("18-35:")) {
                    sum18_35 += Double.parseDouble(v.replace("18-35:", ""));
                    cnt18_35++;
                } else if (v.startsWith("35-50:")) {
                    sum35_50 += Double.parseDouble(v.replace("35-50:", ""));
                    cnt35_50++;
                } else if (v.startsWith("50+:")) {
                    sum50p += Double.parseDouble(v.replace("50+:", ""));
                    cnt50p++;
                }
            }

            if (title.isEmpty()) return;

            String g0_18  = cnt0_18  > 0 ? String.format("%.2f", sum0_18  / cnt0_18)  : "NA";
            String g18_35 = cnt18_35 > 0 ? String.format("%.2f", sum18_35 / cnt18_35) : "NA";
            String g35_50 = cnt35_50 > 0 ? String.format("%.2f", sum35_50 / cnt35_50) : "NA";
            String g50p   = cnt50p   > 0 ? String.format("%.2f", sum50p   / cnt50p)   : "NA";

            context.write(new Text(title), new Text(String.format(
                "0-18: %s  18-35: %s  35-50: %s  50+: %s",
                g0_18, g18_35, g35_50, g50p)));
        }
    }

    public static void main(String[] args) throws Exception {
        // args[0] = ratings_1.txt
        // args[1] = ratings_2.txt
        // args[2] = users.txt
        // args[3] = movies.txt
        // args[4] = output

        // ── Job 1: join userID → ageGroup + ratings ──
        Configuration conf1 = new Configuration();
        Job job1 = Job.getInstance(conf1, "Age Rating Job 1");
        job1.setJarByClass(AgeRatingJob.class);
        job1.setReducerClass(JoinReducer.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(Text.class);

        MultipleInputs.addInputPath(job1,
            new Path(args[0]), TextInputFormat.class, RatingMapper.class);
        MultipleInputs.addInputPath(job1,
            new Path(args[1]), TextInputFormat.class, RatingMapper.class);
        MultipleInputs.addInputPath(job1,
            new Path(args[2]), TextInputFormat.class, UserMapper.class);

        Path tempOutput = new Path("/bai4_temp");
        FileOutputFormat.setOutputPath(job1, tempOutput);
        job1.waitForCompletion(true);

        // ── Job 2: join movieID → title + age ratings ──
        Configuration conf2 = new Configuration();
        Job job2 = Job.getInstance(conf2, "Age Rating Job 2");
        job2.setJarByClass(AgeRatingJob.class);
        job2.setReducerClass(AgeAvgReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);

        MultipleInputs.addInputPath(job2,
            tempOutput, TextInputFormat.class, PassMapper.class);
        MultipleInputs.addInputPath(job2,
            new Path(args[3]), TextInputFormat.class, MovieMapper.class);

        FileOutputFormat.setOutputPath(job2, new Path(args[4]));

        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}