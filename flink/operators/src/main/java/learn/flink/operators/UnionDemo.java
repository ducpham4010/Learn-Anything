package learn.flink.operators;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * {@code union}: gộp nhiều stream cùng kiểu thành một. Không ghép cặp, không đổi record.
 *
 * <p>{@code DataStream<T>.union(DataStream<T>...) → DataStream<T>}
 *
 * <p>Thứ tự trong từng stream nguồn được giữ. Thứ tự xen kẽ giữa các stream nguồn thì không
 * được đảm bảo, nên mỗi lần chạy có thể khác nhau. Stream khác kiểu thì dùng {@code connect}.
 *
 * <p>Chạy: {@code ./run.sh UnionDemo}
 */
public class UnionDemo {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Reading> bikes = env.fromData(
                Reading.of("bike-01", 1000, 10),
                Reading.of("bike-02", 2000, 20)).name("Bikes");
        DataStream<Reading> scooters = env.fromData(
                Reading.of("scooter-01", 1500, 15),
                Reading.of("scooter-02", 2500, 25)).name("Scooters");
        DataStream<Reading> trucks = env.fromData(
                Reading.of("truck-01", 1200, 60)).name("Trucks");

        bikes.union(scooters, trucks).print("all");

        env.execute("union");
    }
}
