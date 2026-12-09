package learn.flink.advanced;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class FilterJob {
    public static void main(String[] args) throws Exception {
        var options = ParameterTool.fromArgs(args);
        int min = options.getInt("min", 0);
        int max = options.getInt("max", 200);
        if (min > max) {
            throw new IllegalArgumentException("--min must be <= --max");
        }

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var input = env.fromData(10, -1, 0, 200, 201).name("Speed samples");
        input.filter(speed -> speed >= min && speed <= max).name("Accept range").print("accepted");
        input.filter(speed -> speed < min || speed > max).name("Reject range").print("rejected");

        env.execute("03 filter and data quality");
    }
}
