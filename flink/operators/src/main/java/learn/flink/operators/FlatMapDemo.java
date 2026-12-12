package learn.flink.operators;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

/**
 * {@code flatMap}: mỗi record vào sinh 0, 1 hoặc nhiều record ra qua {@code Collector.collect(...)}.
 *
 * <p>{@code DataStream<String> → flatMap(FlatMapFunction<String, Reading>) → DataStream<Reading>}
 *
 * <p>Chạy: {@code ./run.sh FlatMapDemo}
 */
public class FlatMapDemo {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // Mỗi dòng là một batch, các reading ngăn cách bởi "|".
        DataStream<String> batches = env.fromData(
                "bike-01,1000,10|bike-01,2000,20",
                "bad-row",
                "bike-02,3000,30");
        batches.print("in");

        batches.flatMap(new SplitBatch()).name("Split batch").print("out");

        // Cùng logic viết bằng lambda: Collector<String> bị xóa generic, nên phải khai báo returns.
        batches.flatMap((String batch, Collector<String> out) -> {
                    for (String part : batch.split("\\|")) {
                        out.collect(part);
                    }
                })
                .returns(Types.STRING)
                .name("Split only")
                .print("parts");

        env.execute("flatMap");
    }

    public static class SplitBatch implements FlatMapFunction<String, Reading> {
        @Override
        public void flatMap(String batch, Collector<Reading> out) {
            for (String part : batch.split("\\|")) {
                try {
                    out.collect(Reading.parse(part));
                } catch (IllegalArgumentException invalid) {
                    // Không gọi collect: record lỗi sinh 0 output.
                }
            }
        }
    }
}
