package learn.flink.operators;

import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * {@code process(ProcessFunction)}: operator tổng quát nhất cho stream chưa keyBy. Hàm tự quyết
 * phát bao nhiêu record, và có thể phát sang side output qua {@code ctx.output(tag, value)}.
 *
 * <p>Side output tách một stream thành nhiều nhánh có kiểu khác nhau mà không cần chạy nhiều filter.
 * Nhánh chính đọc như bình thường, nhánh phụ lấy bằng {@code getSideOutput(tag)}.
 *
 * <p>Chạy: {@code ./run.sh ProcessFunctionDemo}
 */
public class ProcessFunctionDemo {
    // Dấu {} tạo class con ẩn danh để Flink đọc được kiểu String/Reading của tag lúc chạy.
    static final OutputTag<String> INVALID = new OutputTag<String>("invalid") {};
    static final OutputTag<Reading> TOO_FAST = new OutputTag<Reading>("too-fast") {};

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        SingleOutputStreamOperator<Reading> valid = env.fromData(
                        "bike-01,1000,10",
                        "bad-row",
                        "bike-02,2000,150",
                        "bike-01,3000,40")
                .process(new RouteReadings())
                .name("Route readings");

        valid.print("valid");
        valid.getSideOutput(INVALID).print("invalid");
        valid.getSideOutput(TOO_FAST).print("too-fast");

        env.execute("ProcessFunction and side outputs");
    }

    public static class RouteReadings extends ProcessFunction<String, Reading> {
        @Override
        public void processElement(String line, Context ctx, Collector<Reading> out) {
            Reading reading;
            try {
                reading = Reading.parse(line);
            } catch (IllegalArgumentException invalid) {
                ctx.output(INVALID, line);
                return;
            }
            if (reading.speed > 100) {
                ctx.output(TOO_FAST, reading);
            } else {
                out.collect(reading);
            }
        }
    }
}
