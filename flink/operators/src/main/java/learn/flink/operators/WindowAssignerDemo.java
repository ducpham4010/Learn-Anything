package learn.flink.operators;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.api.windowing.windows.Window;
import org.apache.flink.util.Collector;

/**
 * Window assigner quyết định mỗi record rơi vào window nào.
 *
 * <ul>
 *   <li>{@code tumbling}: các khoảng 10 s nối tiếp, không chồng nhau. Mỗi record vào đúng 1 window.</li>
 *   <li>{@code sliding}: window 10 s, cứ 5 s mở một window mới. Mỗi record vào 2 window.</li>
 *   <li>{@code session}: gom các record cách nhau dưới 5 s. Độ dài window phụ thuộc dữ liệu.</li>
 *   <li>{@code count}: {@code countWindow(2)}, đủ 2 record của key thì phát. Không dùng thời gian.</li>
 *   <li>{@code all}: {@code windowAll}, window trên stream chưa keyBy. Luôn chạy parallelism 1.</li>
 * </ul>
 *
 * <p>{@code KeyedStream → window(assigner) → WindowedStream → process/aggregate/reduce → DataStream}
 *
 * <p>Chạy: {@code ./run.sh WindowAssignerDemo --type tumbling} (sliding, session, count, all)
 */
public class WindowAssignerDemo {
    public static void main(String[] args) throws Exception {
        String type = ParameterTool.fromArgs(args).get("type", "tumbling");
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Reading> readings = env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-02", 2000, 20),
                        Reading.of("bike-01", 4000, 30),
                        Reading.of("bike-01", 12000, 40),
                        Reading.of("bike-01", 13000, 50),
                        Reading.of("bike-02", 15000, 60),
                        Reading.of("bike-01", 27000, 70))
                .assignTimestampsAndWatermarks(
                        PerRecordWatermarks.<Reading>create(Duration.ZERO, (reading, previous) -> reading.timestamp));
        KeyedStream<Reading, String> byDevice = readings.keyBy(reading -> reading.deviceId);

        DataStream<String> windows = switch (type) {
            case "tumbling" -> byDevice
                    .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                    .process(new ShowWindow<>());
            case "sliding" -> byDevice
                    .window(SlidingEventTimeWindows.of(Duration.ofSeconds(10), Duration.ofSeconds(5)))
                    .process(new ShowWindow<>());
            case "session" -> byDevice
                    .window(EventTimeSessionWindows.withGap(Duration.ofSeconds(5)))
                    .process(new ShowWindow<>());
            case "count" -> byDevice
                    .countWindow(2)
                    .process(new ShowWindow<>());
            case "all" -> readings
                    .windowAll(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                    .process(new ShowAllWindow());
            default -> throw new IllegalArgumentException("Use --type tumbling, sliding, session, count or all");
        };
        windows.print(type);

        env.execute("Window assigner: " + type);
    }

    public static class ShowWindow<W extends Window> extends ProcessWindowFunction<Reading, String, String, W> {
        @Override
        public void process(String deviceId, Context ctx, Iterable<Reading> readings, Collector<String> out) {
            out.collect(deviceId + " " + describe(ctx.window()) + " timestamps=" + timestamps(readings)
                    + " | phát khi watermark=" + ctx.currentWatermark());
        }
    }

    public static class ShowAllWindow extends ProcessAllWindowFunction<Reading, String, TimeWindow> {
        @Override
        public void process(Context ctx, Iterable<Reading> readings, Collector<String> out) {
            List<String> devices = new ArrayList<>();
            readings.forEach(reading -> devices.add(reading.deviceId + "@" + reading.timestamp));
            out.collect("mọi xe " + describe(ctx.window()) + " readings=" + devices);
        }
    }

    static String describe(Window window) {
        if (window instanceof TimeWindow timeWindow) {
            return "[" + timeWindow.getStart() + ", " + timeWindow.getEnd() + ")";
        }
        return window.toString();
    }

    static List<Long> timestamps(Iterable<Reading> readings) {
        List<Long> result = new ArrayList<>();
        readings.forEach(reading -> result.add(reading.timestamp));
        return result;
    }
}
