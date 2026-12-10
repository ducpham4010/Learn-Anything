package learn.flink.advanced;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class EventTimeJob {
    public static void main(String[] args) throws Exception {
        var options = ParameterTool.fromArgs(args);
        String demo = options.get("demo", "watermarks");
        long delayMs = options.getLong("out-of-order-ms", 2_000);
        long latenessMs = options.getLong("lateness-ms", 0);
        if (delayMs < 0 || latenessMs < 0) {
            throw new IllegalArgumentException("Watermark delay and allowed lateness must be non-negative");
        }

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        WatermarkStrategy<Tuple3<String, Long, Integer>> strategy =
                WatermarkStrategy.<Tuple3<String, Long, Integer>>forGenerator(
                        context -> new OnRecordWatermarks(delayMs))
                        .withTimestampAssigner((reading, previous) -> reading.f1);

        var keyed = env.fromData(
                        Tuple3.of("bike-01", 1_000L, 10),
                        Tuple3.of("bike-01", 4_000L, 20),
                        Tuple3.of("bike-01", 12_500L, 40),
                        Tuple3.of("bike-01", 7_000L, 30),
                        Tuple3.of("bike-01", 18_000L, 50),
                        Tuple3.of("bike-01", 8_000L, 99))
                .name("Fixed event order")
                .assignTimestampsAndWatermarks(strategy).name("Emit watermark on each record")
                .keyBy(reading -> reading.f0);

        switch (demo) {
            case "watermarks" -> keyed.process(new WatermarkProbe()).name("Watermark probe").print("watermark");
            case "windows" -> {
                var tooLate = new OutputTag<Tuple3<String, Long, Integer>>("too-late") {};
                var windows = keyed.window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                        .allowedLateness(Time.milliseconds(latenessMs))
                        .sideOutputLateData(tooLate)
                        .aggregate(new SpeedTotals(), new FormatWindow()).name("Average speed per 10 s window");
                windows.print("window").name("Print windows");
                windows.getSideOutput(tooLate).print("too-late").name("Print too-late");
            }
            default -> throw new IllegalArgumentException("Use --demo watermarks or windows");
        }
        env.execute(demo.equals("watermarks") ? "Event time and watermarks" : "Event-time windows and late data");
    }

    public static class OnRecordWatermarks implements WatermarkGenerator<Tuple3<String, Long, Integer>> {
        private final long delayMs;
        private long maxTimestamp = Long.MIN_VALUE;

        public OnRecordWatermarks(long delayMs) {
            this.delayMs = delayMs;
        }

        @Override
        public void onEvent(Tuple3<String, Long, Integer> event, long timestamp, WatermarkOutput output) {
            maxTimestamp = Math.max(maxTimestamp, timestamp);
            output.emitWatermark(new Watermark(maxTimestamp - delayMs - 1));
        }

        @Override
        public void onPeriodicEmit(WatermarkOutput output) {
            // The lab emits after each record so its event order is reproducible.
        }
    }

    public static class WatermarkProbe extends
            KeyedProcessFunction<String, Tuple3<String, Long, Integer>, String> {
        @Override
        public void processElement(Tuple3<String, Long, Integer> reading, Context ctx, Collector<String> out) {
            out.collect("event=" + ctx.timestamp() + " watermarkBefore=" + ctx.timerService().currentWatermark());
        }
    }

    public static class SpeedTotals implements AggregateFunction<
            Tuple3<String, Long, Integer>, Tuple2<Long, Long>, Tuple2<Long, Long>> {
        @Override
        public Tuple2<Long, Long> createAccumulator() {
            return Tuple2.of(0L, 0L);
        }

        @Override
        public Tuple2<Long, Long> add(Tuple3<String, Long, Integer> reading, Tuple2<Long, Long> totals) {
            return Tuple2.of(totals.f0 + 1, totals.f1 + reading.f2);
        }

        @Override
        public Tuple2<Long, Long> getResult(Tuple2<Long, Long> totals) {
            return totals;
        }

        @Override
        public Tuple2<Long, Long> merge(Tuple2<Long, Long> left, Tuple2<Long, Long> right) {
            return Tuple2.of(left.f0 + right.f0, left.f1 + right.f1);
        }
    }

    public static class FormatWindow
            extends ProcessWindowFunction<Tuple2<Long, Long>, String, String, TimeWindow> {
        @Override
        public void process(String key, Context ctx, Iterable<Tuple2<Long, Long>> values, Collector<String> out) {
            Tuple2<Long, Long> totals = values.iterator().next();
            out.collect("key=" + key + " start=" + ctx.window().getStart() + " end=" + ctx.window().getEnd()
                    + " count=" + totals.f0 + " sum=" + totals.f1 + " avg=" + ((double) totals.f1 / totals.f0));
        }
    }
}
