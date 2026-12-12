package learn.flink.operators;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

/**
 * WatermarkStrategy phát watermark ngay sau mỗi record, dùng cho các demo event time.
 *
 * <p>Công thức giống {@code WatermarkStrategy.forBoundedOutOfOrderness(delay)}:
 * watermark = timestamp lớn nhất đã thấy - delay - 1. Khác biệt duy nhất là thời điểm phát.
 * Bản chuẩn phát định kỳ mỗi 200 ms ({@code pipeline.auto-watermark-interval}), nên với
 * vài record chạy xong trong 1 ms thì watermark chưa kịp phát. Bản này phát sau từng record
 * để output của demo giống nhau ở mọi lần chạy. Xem {@link WatermarkDemo} để so sánh hai cách.
 */
public final class PerRecordWatermarks {
    private PerRecordWatermarks() {
    }

    public static <T> WatermarkStrategy<T> create(Duration delay, SerializableTimestampAssigner<T> timestampOf) {
        long delayMs = delay.toMillis();
        return WatermarkStrategy.<T>forGenerator(context -> new WatermarkGenerator<T>() {
                    private long maxTimestamp = Long.MIN_VALUE + delayMs + 1;

                    @Override
                    public void onEvent(T event, long timestamp, WatermarkOutput output) {
                        maxTimestamp = Math.max(maxTimestamp, timestamp);
                        output.emitWatermark(new Watermark(maxTimestamp - delayMs - 1));
                    }

                    @Override
                    public void onPeriodicEmit(WatermarkOutput output) {
                        // Đã phát trong onEvent.
                    }
                })
                .withTimestampAssigner(timestampOf);
    }
}
