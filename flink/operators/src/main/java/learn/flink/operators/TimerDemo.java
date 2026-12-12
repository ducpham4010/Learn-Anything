package learn.flink.operators;

import java.time.Duration;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Timer trong {@code KeyedProcessFunction}: hẹn Flink gọi {@code onTimer} khi thời gian tới mốc.
 * Event-time timer chạy khi watermark vượt mốc. Processing-time timer chạy theo đồng hồ máy.
 *
 * <p>Bài toán: báo xe "im lặng" khi không có reading mới trong 5 giây event time. Mỗi reading
 * hủy timer cũ của xe và đặt timer mới tại {@code timestamp + 5000}. Timer bị hủy thì không chạy.
 *
 * <p>Chạy: {@code ./run.sh TimerDemo}
 */
public class TimerDemo {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-01", 2000, 20),
                        Reading.of("bike-02", 3000, 30),
                        Reading.of("bike-01", 9000, 40))
                .assignTimestampsAndWatermarks(
                        PerRecordWatermarks.<Reading>create(Duration.ZERO, (reading, previous) -> reading.timestamp))
                .keyBy(reading -> reading.deviceId)
                .process(new InactivityAlert())
                .name("Inactivity alert")
                .print("timer");

        env.execute("Event-time timers");
    }

    public static class InactivityAlert extends KeyedProcessFunction<String, Reading, String> {
        private static final long TIMEOUT_MS = 5000;
        private transient ValueState<Long> pendingTimer;

        @Override
        public void open(OpenContext openContext) {
            pendingTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("pending-timer", Long.class));
        }

        @Override
        public void processElement(Reading reading, Context ctx, Collector<String> out) throws Exception {
            Long previous = pendingTimer.value();
            if (previous != null) {
                ctx.timerService().deleteEventTimeTimer(previous);
            }
            long fireAt = reading.timestamp + TIMEOUT_MS;
            ctx.timerService().registerEventTimeTimer(fireAt);
            pendingTimer.update(fireAt);

            out.collect(ctx.getCurrentKey() + " t=" + reading.timestamp
                    + " watermark=" + ctx.timerService().currentWatermark()
                    + (previous == null ? "" : " | hủy timer " + previous)
                    + " | đặt timer " + fireAt);
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) {
            out.collect(ctx.getCurrentKey() + " onTimer(" + timestamp + ") vì watermark="
                    + ctx.timerService().currentWatermark() + " → im lặng " + TIMEOUT_MS / 1000 + " s");
            pendingTimer.clear();
        }
    }
}
