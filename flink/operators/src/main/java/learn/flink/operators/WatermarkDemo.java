package learn.flink.operators;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

/**
 * {@code assignTimestampsAndWatermarks}: gắn event time cho từng record và phát watermark.
 * Watermark W nghĩa là "từ giờ Flink coi như không còn record có timestamp ≤ W". Window và
 * event-time timer chỉ chạy khi watermark vượt mốc của chúng.
 *
 * <p>Input tới sai thứ tự. Mỗi dòng output cho biết watermark lúc record tới và record đó có trễ không.
 *
 * <ul>
 *   <li>{@code --strategy per-record} (mặc định): watermark phát sau mỗi record, xem {@link PerRecordWatermarks}.</li>
 *   <li>{@code --strategy periodic}: {@code forBoundedOutOfOrderness} chuẩn, phát định kỳ mỗi 200 ms.
 *       Thêm {@code --sleep-ms 300} để record tới chậm như dữ liệu thật.</li>
 * </ul>
 *
 * <p>Chạy: {@code ./run.sh WatermarkDemo} hoặc {@code ./run.sh WatermarkDemo --strategy periodic --sleep-ms 300}
 */
public class WatermarkDemo {
    public static void main(String[] args) throws Exception {
        var params = ParameterTool.fromArgs(args);
        String strategyName = params.get("strategy", "per-record");
        Duration delay = Duration.ofMillis(params.getLong("delay-ms", 2000));
        long sleepMs = params.getLong("sleep-ms", 0);

        WatermarkStrategy<Reading> strategy = switch (strategyName) {
            case "per-record" -> PerRecordWatermarks.create(delay, (reading, previous) -> reading.timestamp);
            case "periodic" -> WatermarkStrategy.<Reading>forBoundedOutOfOrderness(delay)
                    .withTimestampAssigner((reading, previous) -> reading.timestamp);
            default -> throw new IllegalArgumentException("Use --strategy per-record or periodic");
        };

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-01", 4000, 20),
                        Reading.of("bike-01", 3000, 30),
                        Reading.of("bike-01", 9000, 40),
                        Reading.of("bike-01", 7000, 50),
                        Reading.of("bike-01", 5000, 60),
                        Reading.of("bike-01", 12000, 70))
                .map(reading -> {
                    Thread.sleep(sleepMs);
                    return reading;
                })
                .name("Optional delay")
                .assignTimestampsAndWatermarks(strategy)
                .name("Assign event time")
                .process(new ShowWatermark())
                .name("Show watermark")
                .print("wm");

        env.execute("Watermarks");
    }

    public static class ShowWatermark extends ProcessFunction<Reading, String> {
        @Override
        public void processElement(Reading reading, Context ctx, Collector<String> out) {
            long watermark = ctx.timerService().currentWatermark();
            boolean late = ctx.timestamp() <= watermark;
            out.collect("t=" + ctx.timestamp() + " | watermark lúc tới=" + watermark
                    + (late ? " | TRỄ: timestamp ≤ watermark" : ""));
        }
    }
}
