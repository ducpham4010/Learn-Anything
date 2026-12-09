package learn.flink.advanced;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class MapJob {
    public static void main(String[] args) throws Exception {
        int factor = ParameterTool.fromArgs(args).getInt("factor", 2);
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromData("bike-01,10", "bike-02,20", "bike-03,0")
                .name("Three CSV lines")
                .map(line -> {
                    String[] fields = line.split(",", 2);
                    return Tuple2.of(fields[0], Integer.parseInt(fields[1]) * factor);
                })
                .returns(Types.TUPLE(Types.STRING, Types.INT))
                .name("Map CSV to typed tuple")
                .print("mapped");

        env.execute("01 DataStream and map");
    }
}
