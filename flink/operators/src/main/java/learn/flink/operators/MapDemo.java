package learn.flink.operators;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * {@code map}: mỗi record vào sinh đúng một record ra. Kiểu ra có thể khác kiểu vào.
 *
 * <p>{@code DataStream<String> → map(MapFunction<String, Reading>) → DataStream<Reading>}
 *
 * <p>Chạy: {@code ./run.sh MapDemo}. Thêm {@code --without-returns} để thấy lỗi type erasure.
 */
public class MapDemo {
    public static void main(String[] args) throws Exception {
        boolean withoutReturns = ParameterTool.fromArgs(args).has("without-returns");
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<String> lines = env.fromData("bike-01,1000,10", "bike-02,2000,25", "bike-01,3000,40");
        lines.print("in");

        // Lambda trả về class cụ thể: Flink tự suy ra kiểu Reading.
        DataStream<Reading> readings = lines.map(line -> Reading.parse(line)).name("Parse reading");
        readings.print("parsed");

        // Lambda trả về Tuple2<String, Integer>: Java xóa tham số generic khi biên dịch,
        // nên Flink cần .returns(...) để biết hai field là String và Integer.
        var projected = readings.map(reading -> Tuple2.of(reading.deviceId, reading.speed));
        if (!withoutReturns) {
            projected = projected.returns(Types.TUPLE(Types.STRING, Types.INT));
        }
        projected.name("Keep deviceId and speed").print("projected");

        env.execute("map");
    }
}
