package learn.flink.operators;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * {@code filter}: giữ record khi predicate trả về true. Kiểu dữ liệu và nội dung record không đổi.
 *
 * <p>{@code DataStream<Reading> → filter(FilterFunction<Reading>) → DataStream<Reading>}
 *
 * <p>Chạy: {@code ./run.sh FilterDemo}
 */
public class FilterDemo {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Reading> readings = env.fromData(
                Reading.of("bike-01", 1000, 10),
                Reading.of("bike-01", 2000, -1),
                Reading.of("bike-02", 3000, 250),
                Reading.of("bike-02", 4000, 40));
        readings.print("in");

        readings.filter(reading -> reading.speed >= 0 && reading.speed <= 200)
                .name("Speed in 0..200")
                .print("kept");

        env.execute("filter");
    }
}
