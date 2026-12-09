package learn.flink.advanced;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class FlatMapJob {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromData("bike-01|bike-02", "", " bike-03 | |bike-04 ")
                .name("Three batches")
                .flatMap(new SplitDevices())
                .name("Emit zero or more devices")
                .print("device");

        env.execute("02 flatMap");
    }

    public static class SplitDevices implements FlatMapFunction<String, String> {
        @Override
        public void flatMap(String batch, Collector<String> output) {
            for (String token : batch.split("\\|")) {
                String device = token.trim();
                if (!device.isEmpty()) {
                    output.collect(device);
                }
            }
        }
    }
}
