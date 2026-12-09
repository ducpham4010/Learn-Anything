package learn.flink.advanced;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class UnionJob {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var north = env.fromData("bike-01,10", "bike-02,20").name("North input")
                .map(new LabelReading("north")).name("Normalize north");
        var south = env.fromData("bike-01,10", "bike-03,30").name("South input")
                .map(new LabelReading("south")).name("Normalize south");

        north.union(south).print("merged");
        env.execute("15 union streams");
    }

    public static class LabelReading implements MapFunction<String, Tuple3<String, String, Integer>> {
        private final String region;

        public LabelReading(String region) {
            this.region = region;
        }

        @Override
        public Tuple3<String, String, Integer> map(String line) {
            String[] fields = line.split(",", 2);
            return Tuple3.of(region, fields[0], Integer.parseInt(fields[1]));
        }
    }
}
