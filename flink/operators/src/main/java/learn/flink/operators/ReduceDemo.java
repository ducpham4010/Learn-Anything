package learn.flink.operators;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * {@code reduce} trên KeyedStream: gộp record mới vào kết quả cũ của cùng key, phát kết quả sau
 * mỗi record (rolling). Kiểu vào, kiểu state và kiểu ra là một: {@code (T, T) -> T}.
 *
 * <p>{@code KeyedStream<Tuple2<String, Integer>, String> → reduce(ReduceFunction) → DataStream<Tuple2<...>>}
 *
 * <p>Record đầu tiên của một key được phát nguyên trạng, hàm reduce chưa được gọi.
 *
 * <p>Chạy: {@code ./run.sh ReduceDemo}
 */
public class ReduceDemo {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-02", 2000, 20),
                        Reading.of("bike-01", 3000, 30),
                        Reading.of("bike-01", 4000, 5),
                        Reading.of("bike-02", 5000, 25))
                // Kiểu đếm quen thuộc: biến mỗi reading thành (deviceId, 1) rồi cộng dồn theo key.
                .map(reading -> Tuple2.of(reading.deviceId, 1))
                .returns(Types.TUPLE(Types.STRING, Types.INT))
                .keyBy(pair -> pair.f0)
                .reduce((accumulated, next) -> {
                    System.out.println("  reduce(" + accumulated + ", " + next + ")");
                    return Tuple2.of(accumulated.f0, accumulated.f1 + next.f1);
                })
                .name("Running count per device")
                .print("count");

        env.execute("reduce");
    }
}
