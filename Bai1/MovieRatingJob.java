import java.io.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class MovieRatingJob {

    // Mapper cho ratings_1.txt và ratings_2.txt
    public static class RatingMapper
            extends Mapper<Object, Text, Text, Text> {

        private Text movieIdKey  = new Text();
        private Text ratingValue = new Text();

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] parts = line.split(",");
            if (parts.length < 4) return;

            try {
                String movieId = parts[1].trim();
                double rating  = Double.parseDouble(parts[2].trim());
                movieIdKey.set(movieId);
                ratingValue.set(String.format("Rate: %.2f", rating));
                context.write(movieIdKey, ratingValue);
            } catch (NumberFormatException e) {
            }
        }
    }

    // Mapper cho movies.txt
    public static class MovieMapper
            extends Mapper<Object, Text, Text, Text> {

        private Text movieIdKey    = new Text();
        private Text movieNameValue = new Text();

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            String[] parts = line.split(",", 3);
            if (parts.length < 3) return;

            try {
                String movieId   = parts[0].trim();
                String movieName = parts[1].trim();
                movieIdKey.set(movieId);
                movieNameValue.set("Movie: " + movieName);
                context.write(movieIdKey, movieNameValue);
            } catch (Exception e) {
            }
        }
    }

    // Reducer
    public static class RatingReducer
            extends Reducer<Text, Text, Text, Text> {

        private Text outputKey   = new Text();
        private Text outputValue = new Text();

        // Biến lớp để tìm phim có rating cao nhất
        private static String maxMovie  = "";
        private static double maxRating = -1;

        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            double sum       = 0.0;
            int    count     = 0;
            String movieName = "";

            for (Text val : values) {
                String value = val.toString();
                if (value.startsWith("Rate: ")) {
                    String rate = value.replace("Rate: ", "");
                    count += 1;
                    sum   += Double.parseDouble(rate);
                } else {
                    movieName = value.replace("Movie: ", "");
                }
            }

            if (count == 0) return;

            double avg = sum / count;

            // Tìm phim có rating cao nhất (tối thiểu 5 lượt)
            if (count >= 5 && avg > maxRating) {
                maxRating = avg;
                maxMovie  = movieName;
            }

            outputKey.set(String.format("%s", movieName));
            outputValue.set(String.format(
                "Average rating: %.1f (Total ratings: %d)", avg, count));
            context.write(outputKey, outputValue);
        }

        @Override
        protected void cleanup(Context context)
                throws IOException, InterruptedException {
            if (!maxMovie.isEmpty()) {
                context.write(
                    new Text(maxMovie +
                        " is the highest rated movie with an average rating of " +
                        String.format("%.1f", maxRating) +
                        " among movies with at least 5 ratings."),
                    new Text("")
                );
            } else {
                context.write(
                    new Text("No movie has at least 5 ratings."),
                    new Text("")
                );
            }
        }
    }

    // Main
    public static void main(String[] args) throws Exception {
        // args[0] = movies.txt
        // args[1] = ratings_1.txt
        // args[2] = ratings_2.txt
        // args[3] = output

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Movie Rating");

        job.setJarByClass(MovieRatingJob.class);
        job.setReducerClass(RatingReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Dùng MultipleInputs để gán mapper riêng cho từng file
        MultipleInputs.addInputPath(job,
            new Path(args[0]), TextInputFormat.class, MovieMapper.class);
        MultipleInputs.addInputPath(job,
            new Path(args[1]), TextInputFormat.class, RatingMapper.class);
        MultipleInputs.addInputPath(job,
            new Path(args[2]), TextInputFormat.class, RatingMapper.class);

        FileOutputFormat.setOutputPath(job, new Path(args[3]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}