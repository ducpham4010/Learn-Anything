package learn.flink.operators;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/**
 * {@code connect}: nối hai stream có thể khác kiểu vào một operator có hai đầu vào. Hàm có hai
 * phương thức, mỗi phương thức xử lý một stream, và dùng chung state của key.
 *
 * <p>{@code DataStream<Reading>.connect(DataStream<SpeedLimit>) → ConnectedStreams<Reading, SpeedLimit>}
 * {@code → keyBy(..., ...) → process(KeyedCoProcessFunction) → DataStream<String>}
 *
 * <p>Flink không đảm bảo stream nào tới trước. Reading tới khi chưa có limit thì được đệm vào
 * ListState và xử lý khi limit tới. Mỗi lần chạy, dòng "đệm" có thể khác, kết luận OK/VƯỢT thì không.
 *
 * <p>Chạy: {@code ./run.sh ConnectDemo}
 */
public class ConnectDemo {
    public record SpeedLimit(String deviceId, int limit) {
    }

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Reading> readings = env.fromData(
                Reading.of("bike-01", 1000, 40),
                Reading.of("bike-02", 2000, 20),
                Reading.of("bike-01", 3000, 25),
                Reading.of("bike-02", 4000, 35)).name("Readings");
        DataStream<SpeedLimit> limits = env.fromData(
                new SpeedLimit("bike-01", 30),
                new SpeedLimit("bike-02", 30)).name("Speed limits");

        readings.connect(limits)
                // Mỗi stream có KeySelector riêng; hai key phải cùng kiểu và cùng ý nghĩa.
                .keyBy(reading -> reading.deviceId, limit -> limit.deviceId())
                .process(new CheckAgainstLimit())
                .name("Check speed against limit")
                .print("checked");

        env.execute("connect");
    }

    public static class CheckAgainstLimit extends KeyedCoProcessFunction<String, Reading, SpeedLimit, String> {
        private transient ValueState<Integer> limit;
        private transient ListState<Reading> waiting;

        @Override
        public void open(OpenContext openContext) {
            limit = getRuntimeContext().getState(new ValueStateDescriptor<>("limit", Integer.class));
            waiting = getRuntimeContext().getListState(new ListStateDescriptor<>("waiting", Reading.class));
        }

        /** Xử lý stream thứ nhất: readings. */
        @Override
        public void processElement1(Reading reading, Context ctx, Collector<String> out) throws Exception {
            Integer current = limit.value();
            if (current == null) {
                waiting.add(reading);
                out.collect(reading + " | chưa có limit → đệm");
                return;
            }
            out.collect(check(reading, current));
        }

        /** Xử lý stream thứ hai: limits. */
        @Override
        public void processElement2(SpeedLimit speedLimit, Context ctx, Collector<String> out) throws Exception {
            limit.update(speedLimit.limit());
            out.collect(ctx.getCurrentKey() + " nhận limit=" + speedLimit.limit());
            for (Reading reading : waiting.get()) {
                out.collect(check(reading, speedLimit.limit()) + " (lấy từ buffer)");
            }
            waiting.clear();
        }

        private static String check(Reading reading, int limit) {
            return reading + " | limit=" + limit + (reading.speed > limit ? " → VƯỢT" : " → OK");
        }
    }
}
