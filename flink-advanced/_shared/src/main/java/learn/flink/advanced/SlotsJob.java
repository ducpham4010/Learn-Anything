package learn.flink.advanced;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class SlotsJob {
    public static void main(String[] args) throws Exception {
        var options = ParameterTool.fromArgs(args);
        long records = options.getLong("records", 160);
        long delayMs = options.getLong("delay-ms", 75);
        String workerGroup = options.getBoolean("isolate", false) ? "workers" : "default";

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.disableOperatorChaining();
        var source = new DataGeneratorSource<>(number -> number, records, Types.LONG);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Numbers")
                .slotSharingGroup("default")
                // Source subtask khởi động trước có thể nhận cả hai split. rebalance() chia vòng tròn
                // để mỗi map subtask luôn nhận số record như nhau.
                .rebalance()
                .map(new SimulatedIo(delayMs)).name("Simulated I/O")
                .slotSharingGroup(workerGroup)
                .print("work").name("Print results")
                .slotSharingGroup(workerGroup);

        env.execute("Slots and parallelism");
    }

    public static class SimulatedIo extends RichMapFunction<Long, String> {
        private final long delayMs;

        public SimulatedIo(long delayMs) {
            this.delayMs = delayMs;
        }

        @Override
        public String map(Long value) throws InterruptedException {
            Thread.sleep(delayMs);
            return "input=" + value + " worker=" + getRuntimeContext().getTaskInfo().getIndexOfThisSubtask()
                    + " parallelism=" + getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();
        }
    }
}
