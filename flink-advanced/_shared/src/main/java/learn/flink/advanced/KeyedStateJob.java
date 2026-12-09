package learn.flink.advanced;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class KeyedStateJob {
    public static void main(String[] args) throws Exception {
        boolean skew = ParameterTool.fromArgs(args).getBoolean("skew", false);

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var source = new DataGeneratorSource<>(number -> number, 24,
                RateLimiterStrategy.perSecond(12), Types.LONG);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Numbers")
                .keyBy(number -> "bike-" + (skew && number % 4 != 0 ? 0 : number % 7))
                .process(new CountAndNotify())
                .name("Per-key count and first-reading timer")
                .print("state");

        env.execute("04 keyBy, keyed state and timers");
    }

    public static class CountAndNotify extends KeyedProcessFunction<String, Long, String> {
        private transient ValueState<Long> count;

        @Override
        public void open(OpenContext context) throws Exception {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Long.class));
        }

        @Override
        public void processElement(Long number, Context context, Collector<String> out) throws Exception {
            Long previous = count.value();
            long next = previous == null ? 1 : previous + 1;
            count.update(next);
            if (previous == null) {
                long now = context.timerService().currentProcessingTime();
                context.timerService().registerProcessingTimeTimer(now + Duration.ofMillis(150).toMillis());
            }
            out.collect("key=" + context.getCurrentKey() + " input=" + number + " count=" + next
                    + " subtask=" + getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<String> out) throws Exception {
            out.collect("timer key=" + context.getCurrentKey() + " count=" + count.value());
        }
    }
}
