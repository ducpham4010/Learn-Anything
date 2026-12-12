package learn.flink.operators;

import java.time.Duration;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;

/**
 * Late data trong window: {@code allowedLateness} giữ window thêm một khoảng sau khi đã phát,
 * record trễ trong khoảng đó làm window phát lại. {@code sideOutputLateData} nhận record trễ hơn nữa,
 * thay vì để Flink bỏ đi âm thầm.
 *
 * <p>Window [0, 10000) phát khi watermark tới 9999 và bị xóa khi watermark tới 9999 + lateness.
 *
 * <p>Chạy: {@code ./run.sh LateDataDemo} hoặc {@code ./run.sh LateDataDemo --lateness-ms 5000}
 */
public class LateDataDemo {
    static final OutputTag<Reading> TOO_LATE = new OutputTag<Reading>("too-late") {};

    public static void main(String[] args) throws Exception {
        long latenessMs = ParameterTool.fromArgs(args).getLong("lateness-ms", 0);
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        SingleOutputStreamOperator<String> windows = env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-01", 4000, 20),
                        Reading.of("bike-01", 12000, 40),
                        Reading.of("bike-01", 7000, 30),
                        Reading.of("bike-01", 18000, 50),
                        Reading.of("bike-01", 8000, 99),
                        Reading.of("bike-01", 25000, 60))
                .assignTimestampsAndWatermarks(
                        PerRecordWatermarks.<Reading>create(Duration.ZERO, (reading, previous) -> reading.timestamp))
                .keyBy(reading -> reading.deviceId)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                .allowedLateness(Duration.ofMillis(latenessMs))
                .sideOutputLateData(TOO_LATE)
                .process(new WindowAssignerDemo.ShowWindow<>());

        windows.print("window");
        windows.getSideOutput(TOO_LATE).print("too-late");

        env.execute("Late data, lateness " + latenessMs + " ms");
    }
}
