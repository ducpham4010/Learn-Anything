package learn.flink.advanced;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class RecoveryJob {
    public static void main(String[] args) throws Exception {
        var options = ParameterTool.fromArgs(args);
        long checkpointMs = options.getLong("checkpoint-ms", 5_000);
        int rate = options.getInt("rate", 8);
        String stateUid = options.get("state-uid", "count-per-device");

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        Configuration restart = new Configuration();
        restart.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        restart.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 5);
        restart.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(2));
        env.configure(restart, RecoveryJob.class.getClassLoader());
        env.enableCheckpointing(checkpointMs);
        env.setMaxParallelism(128);

        var source = new DataGeneratorSource<>(number -> number, Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(rate), Types.LONG);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Sequence source").uid("sequence")
                .keyBy(number -> "bike-" + number % 8)
                .process(new CountReadings()).uid(stateUid).name("Count per device")
                .print("recovery").uid("recovery-output");
        env.execute("Recovery lab: source progress and keyed state");
    }

    public static class CountReadings extends KeyedProcessFunction<String, Long, String> {
        private transient ValueState<Long> count;

        @Override
        public void open(OpenContext context) throws Exception {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("readings-per-device", Long.class));
        }

        @Override
        public void processElement(Long number, Context context, Collector<String> out) throws Exception {
            Long previous = count.value();
            long next = previous == null ? 1 : previous + 1;
            count.update(next);
            out.collect("key=" + context.getCurrentKey() + " input=" + number + " count=" + next
                    + " subtask=" + getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        }
    }
}
