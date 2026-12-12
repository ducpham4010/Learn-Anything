package learn.flink.operators;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Partitioning: cách record đi từ subtask upstream sang subtask downstream. Record không đổi.
 *
 * <p>Upstream có 2 subtask, mỗi subtask đọc một nửa dãy 1..8. Downstream có 4 subtask.
 * Tiền tố {@code strategy:N>} cho biết subtask downstream N nhận record.
 *
 * <ul>
 *   <li>{@code none}: không gọi gì; parallelism khác nhau nên Flink tự dùng rebalance.</li>
 *   <li>{@code forward}: subtask i → subtask i. Đòi hỏi parallelism bằng nhau, nên demo này báo lỗi.</li>
 *   <li>{@code rebalance}: round-robin qua cả 4 subtask downstream.</li>
 *   <li>{@code rescale}: round-robin trong nhóm cục bộ: upstream 1 → downstream 1, 2; upstream 2 → 3, 4.</li>
 *   <li>{@code shuffle}: ngẫu nhiên.</li>
 *   <li>{@code broadcast}: mỗi record tới cả 4 subtask.</li>
 *   <li>{@code global}: mọi record tới subtask đầu tiên.</li>
 *   <li>{@code keyBy}: theo hash của key {@code n % 3}.</li>
 *   <li>{@code custom}: {@code partitionCustom}, ở đây chọn subtask {@code n % 4}.</li>
 * </ul>
 *
 * <p>Chạy: {@code ./run.sh PartitioningDemo --strategy rescale | sort}
 */
public class PartitioningDemo {
    public static void main(String[] args) throws Exception {
        String strategy = ParameterTool.fromArgs(args).get("strategy", "rebalance");
        var env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Tuple2<Long, Integer>> tagged = env.fromSequence(1, 8).setParallelism(2)
                .map(new TagUpstream()).setParallelism(2).name("Tag upstream subtask");

        DataStream<Tuple2<Long, Integer>> partitioned = switch (strategy) {
            case "none" -> tagged;
            case "forward" -> tagged.forward();
            case "rebalance" -> tagged.rebalance();
            case "rescale" -> tagged.rescale();
            case "shuffle" -> tagged.shuffle();
            case "broadcast" -> tagged.broadcast();
            case "global" -> tagged.global();
            case "keyBy" -> tagged.keyBy(record -> record.f0 % 3);
            case "custom" -> tagged.partitionCustom((Long n, int partitions) -> (int) (n % partitions), record -> record.f0);
            default -> throw new IllegalArgumentException(
                    "Use --strategy none, forward, rebalance, rescale, shuffle, broadcast, global, keyBy or custom");
        };

        partitioned.map(record -> "n=" + record.f0 + " từ upstream " + record.f1 + "/2")
                .returns(Types.STRING)
                .setParallelism(4)
                .name("Downstream")
                .print(strategy)
                .setParallelism(4);

        env.execute("Partitioning: " + strategy);
    }

    public static class TagUpstream extends RichMapFunction<Long, Tuple2<Long, Integer>> {
        @Override
        public Tuple2<Long, Integer> map(Long n) {
            return Tuple2.of(n, getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() + 1);
        }
    }
}
