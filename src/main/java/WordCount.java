import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;
import java.util.Arrays;

public class WordCount {
    private static void wordCount(String fileName) {
        SparkConf sparkConf = new SparkConf().setMaster("local").setAppName("Word Counter");
        JavaSparkContext sparkContext = new JavaSparkContext(sparkConf);

        JavaRDD<String> inputFile = sparkContext.textFile(fileName);
        JavaRDD<String> wordsFile = inputFile.flatMap(content -> Arrays.asList(content.split(" ")).iterator());

        JavaPairRDD<String, Integer> countData = wordsFile
            .mapToPair(content -> new Tuple2<>(content, 1))
            .reduceByKey((x, y) -> (x + y));

        countData.saveAsTextFile("OutputPath");
    }

    public static void main(String[] args) {
        if (args.length == 0) {
            System.out.println("Please Enter A Source File Address.");
            System.exit(0);
        }

        wordCount(args[0]);
    }
}
