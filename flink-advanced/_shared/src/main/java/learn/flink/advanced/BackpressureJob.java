package learn.flink.advanced;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

public class BackpressureJob {
    public static void main(String[] args) throws Exception {
        var options = ParameterTool.fromArgs(args);
        int rate = options.getInt("rate", 400);
        long delay = options.getLong("delay-ms", 20);
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var source = new DataGeneratorSource<>(number -> number + ":" + "x".repeat(8_192),
                Long.MAX_VALUE, RateLimiterStrategy.perSecond(rate), Types.STRING);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Rate-limited generator")
                .map(new SlowWork(delay)).startNewChain().name("Simulated I/O")
                .sinkTo(new DiscardingSink<>()).name("Discard result");
        env.execute("10 metrics and backpressure");
    }

    public static class SlowWork extends RichMapFunction<String, String> {
        private final long delay;
        private transient Counter processed;

        public SlowWork(long delay) {
            this.delay = delay;
        }

        @Override
        public void open(OpenContext context) {
            processed = getRuntimeContext().getMetricGroup().counter("lab_processed");
        }

        @Override
        public String map(String payload) throws InterruptedException {
            if (delay > 0) {
                Thread.sleep(delay);
            }
            processed.inc();
            return payload;
        }
    }
}
