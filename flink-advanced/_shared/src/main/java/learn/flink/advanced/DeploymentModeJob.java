package learn.flink.advanced;

import java.net.InetAddress;
import java.net.UnknownHostException;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Bài 02: cùng một JAR chạy ở session mode và application mode.
 *
 * <p>Dòng {@code [main]} cho biết JVM nào đang chạy {@code main()}. Dòng {@code mode>} cho biết
 * TaskManager nào chạy record.
 */
public class DeploymentModeJob {
    public static void main(String[] args) throws Exception {
        var options = ParameterTool.fromArgs(args);
        String app = options.get("name", "A");
        long records = options.getLong("records", Long.MAX_VALUE);
        int rate = options.getInt("rate", 1);

        // sun.java.command chứa main class của JVM hiện tại, ví dụ CliFrontend hoặc
        // StandaloneApplicationClusterEntryPoint.
        String jvm = System.getProperty("sun.java.command", "unknown").split(" ")[0];
        System.out.println("[main] app=" + app + " main() is running in JVM " + jvm + " on host " + host());
        if (rate <= 0) {
            throw new IllegalArgumentException("--rate must be greater than 0");
        }

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        var ticks = new DataGeneratorSource<>(n -> n, records, RateLimiterStrategy.perSecond(rate), Types.LONG);
        env.fromSource(ticks, WatermarkStrategy.noWatermarks(), "Ticks")
                .map(new TagWithTaskManager(app)).name("Tag with TaskManager")
                .print("mode").name("Print");
        env.execute("Deployment mode / " + app);
    }

    /** Chạy trên TaskManager: gắn tên ứng dụng và IP của TaskManager vào từng record. */
    public static class TagWithTaskManager extends RichMapFunction<Long, String> {
        private final String app;

        public TagWithTaskManager(String app) {
            this.app = app;
        }

        @Override
        public String map(Long tick) {
            return "app=" + app + " tick=" + tick + " taskmanager=" + host();
        }
    }

    static String host() {
        try {
            var local = InetAddress.getLocalHost();
            return local.getHostName() + "/" + local.getHostAddress();
        } catch (UnknownHostException e) {
            return "unknown-host";
        }
    }
}
