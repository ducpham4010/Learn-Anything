package learn.flink.operators;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Các aggregation dựng sẵn trên KeyedStream: {@code sum}, {@code min}, {@code max}, {@code minBy}, {@code maxBy}.
 * Cũng phát kết quả sau mỗi record như reduce.
 *
 * <p>Điểm hay nhầm: {@code max("speed")} chỉ cập nhật field speed, các field khác giữ từ record đầu
 * tiên của key. {@code maxBy("speed")} trả về nguyên record có speed lớn nhất.
 *
 * <p>Chạy: {@code ./run.sh RollingAggregationDemo --agg max} (sum, min, minBy, max, maxBy)
 */
public class RollingAggregationDemo {
    public static void main(String[] args) throws Exception {
        String agg = ParameterTool.fromArgs(args).get("agg", "max");
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        KeyedStream<Reading, String> byDevice = env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-01", 2000, 30),
                        Reading.of("bike-02", 2500, 50),
                        Reading.of("bike-01", 3000, 20),
                        Reading.of("bike-01", 4000, 5))
                .keyBy(reading -> reading.deviceId);

        // Reading là POJO nên chọn field bằng tên. Với Tuple thì dùng vị trí, ví dụ sum(1).
        DataStream<Reading> result = switch (agg) {
            case "sum" -> byDevice.sum("speed");
            case "min" -> byDevice.min("speed");
            case "minBy" -> byDevice.minBy("speed");
            case "max" -> byDevice.max("speed");
            case "maxBy" -> byDevice.maxBy("speed");
            default -> throw new IllegalArgumentException("Use --agg sum, min, minBy, max or maxBy");
        };
        result.print(agg);

        env.execute("Rolling " + agg);
    }
}
