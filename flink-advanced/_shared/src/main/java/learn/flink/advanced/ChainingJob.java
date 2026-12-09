package learn.flink.advanced;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class ChainingJob {
    public static void main(String[] args) throws Exception {
        String mode = ParameterTool.fromArgs(args).get("mode", "chained");
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var source = new DataGeneratorSource<>(number -> number, 16, Types.LONG);
        DataStream<String> labeled = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Numbers")
                .map(new LabelOrigin()).name("Origin label");

        DataStream<String> beforeDestination = switch (mode) {
            case "chained" -> labeled;
            case "unchained" -> {
                env.disableOperatorChaining();
                yield labeled;
            }
            case "shuffle" -> labeled.rebalance();
            default -> throw new IllegalArgumentException("Use --mode chained, unchained or shuffle");
        };

        beforeDestination.map(new LabelDestination()).name("Destination label").print("route");
        env.execute("08 operator chaining and shuffle / " + mode);
    }

    public static class LabelOrigin extends RichMapFunction<Long, String> {
        @Override
        public String map(Long value) {
            return "input=" + value + " origin=" + getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        }
    }

    public static class LabelDestination extends RichMapFunction<String, String> {
        @Override
        public String map(String value) {
            return value + " destination=" + getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        }
    }
}
