package learn.flink.operators;

import java.time.Duration;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.WindowedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * Window function quyết định window tính gì và tính lúc nào.
 *
 * <ul>
 *   <li>{@code reduce}: gộp dần từng record khi nó tới, state chỉ giữ một giá trị. Kiểu ra = kiểu vào.</li>
 *   <li>{@code aggregate}: như reduce nhưng accumulator và kết quả có thể khác kiểu, ví dụ (count, sum) → avg.</li>
 *   <li>{@code process}: giữ toàn bộ record tới khi window đóng, rồi nhận cả Iterable cùng thông tin window.</li>
 *   <li>{@code aggregate-process}: aggregate gộp dần, rồi ProcessWindowFunction nhận đúng 1 kết quả để gắn
 *       thông tin window. Cách này ít state như aggregate mà vẫn biết window bắt đầu, kết thúc lúc nào.</li>
 * </ul>
 *
 * <p>Chạy: {@code ./run.sh WindowFunctionDemo --fn aggregate} (reduce, aggregate, process, aggregate-process)
 */
public class WindowFunctionDemo {
    public static void main(String[] args) throws Exception {
        String fn = ParameterTool.fromArgs(args).get("fn", "aggregate");
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        WindowedStream<Reading, String, TimeWindow> windowed = env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-01", 4000, 20),
                        Reading.of("bike-01", 7000, 30),
                        Reading.of("bike-01", 12000, 40))
                .assignTimestampsAndWatermarks(
                        PerRecordWatermarks.<Reading>create(Duration.ZERO, (reading, previous) -> reading.timestamp))
                .keyBy(reading -> reading.deviceId)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)));

        switch (fn) {
            case "reduce" -> windowed
                    .reduce((fastest, next) -> {
                        System.out.println("  reduce(" + fastest + ", " + next + ")");
                        return next.speed > fastest.speed ? next : fastest;
                    })
                    .print("fastest");
            case "aggregate" -> windowed.aggregate(new AverageSpeed()).print("avg");
            case "process" -> windowed.process(new AverageInProcess()).print("process");
            case "aggregate-process" -> windowed.aggregate(new AverageSpeed(), new LabelWindow()).print("labeled");
            default -> throw new IllegalArgumentException("Use --fn reduce, aggregate, process or aggregate-process");
        }

        env.execute("Window function: " + fn);
    }

    /** IN = Reading, ACC = (count, sum), OUT = trung bình. */
    public static class AverageSpeed implements AggregateFunction<Reading, Tuple2<Long, Long>, Double> {
        @Override
        public Tuple2<Long, Long> createAccumulator() {
            return Tuple2.of(0L, 0L);
        }

        @Override
        public Tuple2<Long, Long> add(Reading reading, Tuple2<Long, Long> acc) {
            Tuple2<Long, Long> next = Tuple2.of(acc.f0 + 1, acc.f1 + reading.speed);
            System.out.println("  add(t=" + reading.timestamp + ") acc=" + acc + " → " + next);
            return next;
        }

        @Override
        public Double getResult(Tuple2<Long, Long> acc) {
            System.out.println("  getResult(" + acc + ")");
            return (double) acc.f1 / acc.f0;
        }

        @Override
        public Tuple2<Long, Long> merge(Tuple2<Long, Long> left, Tuple2<Long, Long> right) {
            return Tuple2.of(left.f0 + right.f0, left.f1 + right.f1);
        }
    }

    public static class AverageInProcess extends ProcessWindowFunction<Reading, String, String, TimeWindow> {
        @Override
        public void process(String deviceId, Context ctx, Iterable<Reading> readings, Collector<String> out) {
            long count = 0;
            long sum = 0;
            for (Reading reading : readings) {
                count++;
                sum += reading.speed;
            }
            System.out.println("  process nhận " + count + " reading cùng lúc");
            out.collect(deviceId + " [" + ctx.window().getStart() + ", " + ctx.window().getEnd() + ") avg="
                    + ((double) sum / count));
        }
    }

    public static class LabelWindow extends ProcessWindowFunction<Double, String, String, TimeWindow> {
        @Override
        public void process(String deviceId, Context ctx, Iterable<Double> averages, Collector<String> out) {
            out.collect(deviceId + " [" + ctx.window().getStart() + ", " + ctx.window().getEnd() + ") avg="
                    + averages.iterator().next());
        }
    }
}
