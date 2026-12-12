package learn.flink.operators;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * {@code keyBy}: không đổi record, chỉ quyết định subtask nào của operator kế tiếp nhận record.
 * Mọi record cùng key luôn tới cùng một subtask, nhờ đó state và timer theo key nằm đúng một chỗ.
 *
 * <p>{@code DataStream<Reading> → keyBy(KeySelector<Reading, String>) → KeyedStream<Reading, String>}
 *
 * <p>Flink băm key thành key group (0..maxParallelism-1), rồi chia các key group thành dải liên tiếp
 * cho từng subtask. Demo in cả subtask tính trước theo công thức đó và subtask thực nhận record.
 *
 * <p>Chạy: {@code ./run.sh KeyByDemo} hoặc {@code ./run.sh KeyByDemo --parallelism 2}
 */
public class KeyByDemo {
    public static void main(String[] args) throws Exception {
        int parallelism = ParameterTool.fromArgs(args).getInt("parallelism", 3);
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.setMaxParallelism(128);

        DataStream<Reading> readings = env.fromData(
                Reading.of("bike-01", 1000, 10),
                Reading.of("bike-02", 2000, 20),
                Reading.of("bike-03", 3000, 30),
                Reading.of("bike-01", 4000, 40),
                Reading.of("bike-04", 5000, 50),
                Reading.of("bike-02", 6000, 60));

        KeyedStream<Reading, String> byDevice = readings.keyBy(reading -> reading.deviceId);

        byDevice.map(new ShowSubtask()).name("Show receiving subtask").print("keyed");

        env.execute("keyBy");
    }

    public static class ShowSubtask extends RichMapFunction<Reading, String> {
        @Override
        public String map(Reading reading) {
            var task = getRuntimeContext().getTaskInfo();
            int maxParallelism = task.getMaxNumberOfParallelSubtasks();
            int parallelism = task.getNumberOfParallelSubtasks();
            int keyGroup = KeyGroupRangeAssignment.assignToKeyGroup(reading.deviceId, maxParallelism);
            int expected = KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup(
                    maxParallelism, parallelism, keyGroup);
            // getIndexOfThisSubtask() đếm từ 0. Cộng 1 để khớp tiền tố "keyed:N>" của print và log Flink.
            return reading + " | keyGroup=" + keyGroup
                    + " | tính trước: subtask " + (expected + 1) + "/" + parallelism
                    + " | thực nhận: subtask " + (task.getIndexOfThisSubtask() + 1) + "/" + parallelism;
        }
    }
}
