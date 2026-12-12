package learn.flink.operators;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Broadcast state: gửi mỗi record của một stream nhỏ (rule, cấu hình) tới mọi subtask của operator,
 * mỗi subtask giữ một bản rule trong state. Stream lớn (event) vẫn được chia cho các subtask như thường.
 *
 * <p>{@code rules.broadcast(descriptor) → BroadcastStream}, rồi
 * {@code events.connect(broadcastStream).process(BroadcastProcessFunction)}.
 *
 * <p>Rule đầu tiên tới ngay, rule thứ hai tới sau khoảng 2 giây. Event tới đều đặn 2 record mỗi giây,
 * nên các event sau đổi từ OK sang ALERT. Event nằm sát thời điểm rule tới có thể khác giữa các lần chạy.
 *
 * <p>Chạy: {@code ./run.sh BroadcastStateDemo}
 */
public class BroadcastStateDemo {
    static final MapStateDescriptor<String, Integer> RULES =
            new MapStateDescriptor<>("rules", Types.STRING, Types.INT);

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        // DataGeneratorSource sinh record theo nhịp để giả lập dữ liệu tới dần theo thời gian.
        var ruleSource = new DataGeneratorSource<>(
                index -> Tuple2.of("max-speed", index == 0 ? 50 : 30),
                2, RateLimiterStrategy.perSecond(0.5), Types.TUPLE(Types.STRING, Types.INT));
        var eventSource = new DataGeneratorSource<>(
                index -> Reading.of(index % 2 == 0 ? "bike-01" : "bike-02", index * 500, 40),
                8, RateLimiterStrategy.perSecond(2), Types.POJO(Reading.class));

        BroadcastStream<Tuple2<String, Integer>> rules = env
                .fromSource(ruleSource, WatermarkStrategy.noWatermarks(), "Rules").setParallelism(1)
                .broadcast(RULES);
        DataStream<Reading> events = env
                .fromSource(eventSource, WatermarkStrategy.noWatermarks(), "Events").setParallelism(1);

        events.connect(rules)
                .process(new ApplyRule())
                .name("Apply max-speed rule")
                .print("rule");

        env.execute("Broadcast state");
    }

    public static class ApplyRule extends BroadcastProcessFunction<Reading, Tuple2<String, Integer>, String> {
        /** Event: chỉ được đọc broadcast state. */
        @Override
        public void processElement(Reading reading, ReadOnlyContext ctx, Collector<String> out) throws Exception {
            Integer maxSpeed = ctx.getBroadcastState(RULES).get("max-speed");
            String verdict = maxSpeed == null ? "chưa có rule" : reading.speed > maxSpeed ? "ALERT" : "OK";
            out.collect(subtask() + " | " + reading + " | max-speed=" + maxSpeed + " → " + verdict);
        }

        /** Rule: mọi subtask đều nhận và cập nhật bản state của mình theo cùng một cách. */
        @Override
        public void processBroadcastElement(Tuple2<String, Integer> rule, Context ctx, Collector<String> out)
                throws Exception {
            ctx.getBroadcastState(RULES).put(rule.f0, rule.f1);
            out.collect(subtask() + " | nhận rule " + rule.f0 + "=" + rule.f1);
        }

        private String subtask() {
            var task = getRuntimeContext().getTaskInfo();
            return "subtask " + (task.getIndexOfThisSubtask() + 1) + "/" + task.getNumberOfParallelSubtasks();
        }
    }
}
