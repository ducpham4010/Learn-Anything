package learn.flink.advanced;

import java.net.InetAddress;
import java.net.UnknownHostException;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;

/**
 * Bài 01: ánh xạ từng dòng DataStream API sang operator, task, subtask, slot và thread.
 *
 * <p>Mỗi record ghi lại tên thread và IP của TaskManager ở hai phía của keyBy, nên log cho biết
 * record đã đi qua subtask nào, trong JVM nào.
 */
public class AnatomyJob {
    public static void main(String[] args) throws Exception {
        var options = ParameterTool.fromArgs(args);
        long records = options.getLong("records", 1_000);
        int rate = options.getInt("rate", 2);
        boolean chaining = options.getBoolean("chaining", true);

        // [0] Chạy trong client (session mode) hoặc JobManager (application mode). Chưa xử lý record nào.
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        if (!chaining) {
            env.disableOperatorChaining();
        }

        var numbers = new DataGeneratorSource<>(n -> n, records, RateLimiterStrategy.perSecond(rate), Types.LONG);
        env.fromSource(numbers, WatermarkStrategy.noWatermarks(), "Numbers") // [1] operator Source
                .map(new ToReading()).name("To reading")                     // [2] operator map
                .filter(reading -> reading.speed >= 0).name("Drop negative") // [3] operator filter
                .keyBy(reading -> reading.device)                            // [4] cách chia dữ liệu, không phải operator
                .process(new CountPerDevice()).name("Count per device")      // [5] operator keyed process
                .print("anatomy").name("Print");                             // [6] operator sink

        // [7] Dựng StreamGraph từ các bước trên và nộp cho JobManager. JobManager gộp chain thành JobGraph.
        env.execute("Cluster anatomy");
    }

    /** Kiểu record đi qua keyBy. Lớp public, constructor rỗng và field public nên Flink dùng POJO serializer. */
    public static class Reading {
        public String device;
        public long input;
        public int speed;
        public String beforeKeyBy;

        public Reading() {
        }
    }

    /** Chạy trong task phía trước keyBy. */
    public static class ToReading extends RichMapFunction<Long, Reading> {
        @Override
        public Reading map(Long number) {
            var reading = new Reading();
            reading.input = number;
            reading.device = "bike-" + number % 3;
            reading.speed = number % 5 == 4 ? -1 : (int) (number % 5) * 10;
            reading.beforeKeyBy = where();
            return reading;
        }
    }

    /** Chạy trong task phía sau keyBy. Mỗi key có một bộ đếm riêng trong keyed state. */
    public static class CountPerDevice extends KeyedProcessFunction<String, Reading, String> {
        private transient ValueState<Long> count;

        @Override
        public void open(OpenContext context) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("valid-readings", Long.class));
        }

        @Override
        public void processElement(Reading reading, Context context, Collector<String> out) throws Exception {
            Long previous = count.value();
            long next = previous == null ? 1 : previous + 1;
            count.update(next);
            out.collect("key=" + reading.device + " input=" + reading.input + " speed=" + reading.speed
                    + " count=" + next
                    + " | before keyBy: " + reading.beforeKeyBy
                    + " | after keyBy: " + where());
        }
    }

    /** Tên thread của task (chứa tên chain, chỉ số subtask và attempt) và IP của TaskManager. */
    static String where() {
        return "[" + Thread.currentThread().getName() + "] @ " + ip();
    }

    static String ip() {
        try {
            return InetAddress.getLocalHost().getHostAddress();
        } catch (UnknownHostException e) {
            return "unknown-host";
        }
    }
}
