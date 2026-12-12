package learn.flink.operators;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

/**
 * Async I/O: gọi dịch vụ ngoài (DB, HTTP) mà không chặn thread của operator. Nhiều request chạy
 * song song, tối đa {@code capacity} request đang chờ trên mỗi subtask.
 *
 * <ul>
 *   <li>{@code orderedWait}: phát kết quả theo đúng thứ tự record vào.</li>
 *   <li>{@code unorderedWait}: phát ngay khi request nào xong trước.</li>
 * </ul>
 *
 * <p>Lookup giả lập có độ trễ khác nhau theo xe. bike-04 chậm hơn timeout 1 s nên đi vào {@code timeout()}.
 *
 * <p>Chạy: {@code ./run.sh AsyncIoDemo --mode unordered} hoặc {@code --mode ordered}
 */
public class AsyncIoDemo {
    public static void main(String[] args) throws Exception {
        String mode = ParameterTool.fromArgs(args).get("mode", "unordered");
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Reading> readings = env.fromData(
                Reading.of("bike-01", 1000, 10),
                Reading.of("bike-02", 2000, 20),
                Reading.of("bike-03", 3000, 30),
                Reading.of("bike-04", 4000, 40));

        DataStream<String> enriched = switch (mode) {
            case "ordered" -> AsyncDataStream.orderedWait(readings, new LookupOwner(), 1, TimeUnit.SECONDS, 10);
            case "unordered" -> AsyncDataStream.unorderedWait(readings, new LookupOwner(), 1, TimeUnit.SECONDS, 10);
            default -> throw new IllegalArgumentException("Use --mode ordered or unordered");
        };
        enriched.print(mode);

        env.execute("Async I/O: " + mode);
    }

    public static class LookupOwner extends RichAsyncFunction<Reading, String> {
        private static final Map<String, Long> LATENCY_MS =
                Map.of("bike-01", 600L, "bike-02", 300L, "bike-03", 50L, "bike-04", 2000L);
        private static final Map<String, String> OWNERS =
                Map.of("bike-01", "An", "bike-02", "Binh", "bike-03", "Chi", "bike-04", "Dung");

        private transient ExecutorService pool;

        @Override
        public void open(OpenContext openContext) {
            // Thay cho client bất đồng bộ của DB/HTTP trong job thật.
            pool = Executors.newFixedThreadPool(4);
        }

        @Override
        public void asyncInvoke(Reading reading, ResultFuture<String> resultFuture) {
            long latency = LATENCY_MS.get(reading.deviceId);
            CompletableFuture.supplyAsync(() -> {
                        sleep(latency);
                        return OWNERS.get(reading.deviceId);
                    }, pool)
                    .thenAccept(owner -> resultFuture.complete(
                            List.of(reading.deviceId + " của " + owner + " (lookup " + latency + " ms)")));
        }

        @Override
        public void timeout(Reading reading, ResultFuture<String> resultFuture) {
            // Mặc định timeout làm job lỗi. Ghi đè để phát giá trị dự phòng.
            resultFuture.complete(List.of(reading.deviceId + " của ? (timeout sau 1000 ms)"));
        }

        @Override
        public void close() {
            pool.shutdownNow();
        }

        private static void sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
