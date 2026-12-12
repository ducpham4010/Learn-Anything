package learn.flink.operators;

import java.util.Map;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Rich function: phiên bản {@code RichMapFunction}, {@code RichFlatMapFunction}, ... có thêm vòng đời
 * {@code open()} và {@code close()}, cùng {@code getRuntimeContext()} để lấy thông tin subtask,
 * state và metric.
 *
 * <p>{@code open()} chạy một lần cho mỗi subtask, trước record đầu tiên. Đây là chỗ tạo kết nối DB,
 * HTTP client hay nạp bảng tra cứu. {@code map()} chạy với từng record. {@code close()} chạy khi
 * subtask kết thúc.
 *
 * <p>Chạy: {@code ./run.sh RichFunctionDemo}
 */
public class RichFunctionDemo {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-02", 2000, 20),
                        Reading.of("bike-03", 3000, 30),
                        Reading.of("bike-04", 4000, 40))
                .map(new EnrichWithOwner())
                .name("Enrich with owner")
                .print("enriched");

        env.execute("Rich function lifecycle");
    }

    public static class EnrichWithOwner extends RichMapFunction<Reading, String> {
        // transient: không gửi field này cùng function lên TaskManager; open() tạo lại ở đó.
        private transient Map<String, String> owners;
        private transient String subtask;

        @Override
        public void open(OpenContext openContext) {
            var task = getRuntimeContext().getTaskInfo();
            subtask = (task.getIndexOfThisSubtask() + 1) + "/" + task.getNumberOfParallelSubtasks();
            owners = Map.of("bike-01", "An", "bike-02", "Binh", "bike-03", "Chi");
            System.out.println("open() subtask " + subtask + ": nạp " + owners.size() + " owner");
        }

        @Override
        public String map(Reading reading) {
            return reading.deviceId + " của " + owners.getOrDefault(reading.deviceId, "không rõ")
                    + " (subtask " + subtask + ")";
        }

        @Override
        public void close() {
            System.out.println("close() subtask " + subtask);
        }
    }
}
