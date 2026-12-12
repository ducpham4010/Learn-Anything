package learn.flink.operators;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Khung của mọi job DataStream: environment → source → transformation → sink → execute.
 *
 * <p>Các lời gọi {@code fromData}, {@code map}, {@code print} chỉ ghi thêm node vào graph.
 * Không record nào chạy cho tới {@code env.execute(...)}. Đọc job lớn, hãy tìm 5 phần này trước.
 *
 * <p>Chạy: {@code ./run.sh JobSkeletonDemo} hoặc {@code ./run.sh JobSkeletonDemo --plan}
 */
public class JobSkeletonDemo {
    public static void main(String[] args) throws Exception {
        boolean planOnly = ParameterTool.fromArgs(args).has("plan");

        // 1. Environment: nơi giữ graph và cấu hình. Chạy bằng java thì đây là MiniCluster local.
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 2. Source: tạo DataStream đầu tiên.
        DataStream<String> lines = env.fromData("bike-01,1000,10", "bike-02,2000,25").name("Two lines");

        // 3. Transformation: mỗi lời gọi trả về một DataStream mới.
        DataStream<Reading> readings = lines.map(line -> {
            System.out.println("  map đang chạy với " + line);
            return Reading.parse(line);
        }).name("Parse reading");

        // 4. Sink: điểm cuối của nhánh.
        readings.print("out").name("Print readings");

        if (planOnly) {
            System.out.println(env.getExecutionPlan());
            return;
        }

        System.out.println("Đã dựng xong graph, chưa record nào chạy.");
        // 5. Execute: submit graph, chờ job kết thúc vì source có giới hạn.
        JobExecutionResult result = env.execute("Job skeleton");
        System.out.println("Job kết thúc sau " + result.getNetRuntime() + " ms.");
    }
}
