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

public class GenreRatingJob {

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
            } catch (NumberFormatException e) {}
        }
    }

    // Mapper cho movies.txt
    public static class MovieMapper
            extends Mapper<Object, Text, Text, Text> {

        private Text movieIdKey = new Text();
        private Text genreValue = new Text();

        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;
            String[] parts = line.split(",", 3);
            if (parts.length < 3) return;
            String movieId = parts[0].trim();
            String genres  = parts[2].trim();
            String[] genreList = genres.split("\\|");
            for (String genre : genreList) {
                movieIdKey.set(movieId);
                genreValue.set("Genre: " + genre.trim());
                context.write(movieIdKey, genreValue);
            }
        }
    }

    // Reducer Job 1: movieId → emit (genre, avgRating)
    public static class GenreReducer
        extends Reducer<Text, Text, Text, Text> {

    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        java.util.List<String> genres  = new java.util.ArrayList<>();
        java.util.List<Double> ratings = new java.util.ArrayList<>();

        for (Text val : values) {
            String v = val.toString();
            if (v.startsWith("Rate: ")) {
                ratings.add(Double.parseDouble(v.replace("Rate: ", "")));
            } else if (v.startsWith("Genre: ")) {
                genres.add(v.replace("Genre: ", ""));
            }
        }

        if (ratings.isEmpty() || genres.isEmpty()) return;

        // Emit từng rating riêng lẻ cho từng genre
        for (String genre : genres) {
            for (double rating : ratings) {
                context.write(new Text(genre),
                    new Text(String.valueOf(rating)));
            }
        }
    }
}

    // Mapper Job 2: đọc output của Job 1 (tab-separated)
    public static class PassMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;
            // Định dạng: "genre\tavgRating"
            String[] parts = line.split("\t");
            if (parts.length < 2) return;
            context.write(new Text(parts[0].trim()),
                new Text(parts[1].trim()));
        }
    }

    // Reducer Job 2: tổng hợp avg rating theo từng genre
    public static class GenreSummaryReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            double sum   = 0;
            int    count = 0;
            for (Text val : values) {
                sum += Double.parseDouble(val.toString());
                count++;
            }
            double avg = sum / count;
            context.write(key, new Text(String.format(
                "Avg: %.2f, Count: %d", avg, count)));
        }
    }

    public static void main(String[] args) throws Exception {
        // ── Job 1 ──
        Configuration conf1 = new Configuration();
        Job job1 = Job.getInstance(conf1, "Genre Rating Job 1");
        job1.setJarByClass(GenreRatingJob.class);
        job1.setReducerClass(GenreReducer.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(Text.class);

        MultipleInputs.addInputPath(job1,
            new Path(args[0]), TextInputFormat.class, MovieMapper.class);
        MultipleInputs.addInputPath(job1,
            new Path(args[1]), TextInputFormat.class, RatingMapper.class);
        MultipleInputs.addInputPath(job1,
            new Path(args[2]), TextInputFormat.class, RatingMapper.class);

        Path tempOutput = new Path("/bai2_temp");
        FileOutputFormat.setOutputPath(job1, tempOutput);
        job1.waitForCompletion(true);

        // ── Job 2 ──
        Configuration conf2 = new Configuration();
        Job job2 = Job.getInstance(conf2, "Genre Summary Job 2");
        job2.setJarByClass(GenreRatingJob.class);
        job2.setMapperClass(PassMapper.class);
        job2.setReducerClass(GenreSummaryReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job2, tempOutput);
        FileOutputFormat.setOutputPath(job2, new Path(args[3]));

        System.exit(job2.waitForCompletion(true) ? 0 : 1);
    }
}