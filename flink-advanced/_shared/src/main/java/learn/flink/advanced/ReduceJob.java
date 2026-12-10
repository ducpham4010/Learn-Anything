package learn.flink.advanced;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class ReduceJob {
    public static void main(String[] args) throws Exception {
        String mode = ParameterTool.fromArgs(args).get("mode", "sum");
        if (!mode.equals("sum") && !mode.equals("max")) {
            throw new IllegalArgumentException("Use --mode sum or max");
        }
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromData(Tuple2.of("bike-01", 10), Tuple2.of("bike-02", 7),
                        Tuple2.of("bike-01", 2), Tuple2.of("bike-01", 18), Tuple2.of("bike-02", 6))
                .name("Five readings")
                .keyBy(reading -> reading.f0)
                .reduce((previous, next) -> Tuple2.of(previous.f0,
                        mode.equals("sum") ? previous.f1 + next.f1 : Math.max(previous.f1, next.f1)))
                .name("Rolling " + mode + " per device")
                .print(mode);
        env.execute("Rolling reduce");
    }
}
