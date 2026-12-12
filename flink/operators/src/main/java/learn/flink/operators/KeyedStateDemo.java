package learn.flink.operators;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Keyed state: biến do Flink quản lý, mỗi key có một bản riêng và được lưu vào checkpoint.
 *
 * <ul>
 *   <li>{@code ValueState<T>}: một giá trị, ví dụ số reading đã thấy.</li>
 *   <li>{@code ListState<T>}: một danh sách, ví dụ 3 tốc độ gần nhất.</li>
 *   <li>{@code MapState<K, V>}: một map, ví dụ số reading theo dải tốc độ.</li>
 * </ul>
 *
 * <p>Handle state tạo trong {@code open()} từ một descriptor (tên + kiểu). Khi {@code processElement}
 * chạy, Flink tự trỏ handle vào bản state của key hiện tại.
 *
 * <p>Chạy: {@code ./run.sh KeyedStateDemo}
 */
public class KeyedStateDemo {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromData(
                        Reading.of("bike-01", 1000, 10),
                        Reading.of("bike-02", 1500, 50),
                        Reading.of("bike-01", 2000, 25),
                        Reading.of("bike-01", 3000, 45),
                        Reading.of("bike-01", 4000, 50),
                        Reading.of("bike-02", 5000, 15))
                .keyBy(reading -> reading.deviceId)
                .process(new TrackDevice())
                .name("Track device state")
                .print("state");

        env.execute("Keyed state");
    }

    public static class TrackDevice extends KeyedProcessFunction<String, Reading, String> {
        private static final List<String> BANDS = List.of("slow", "normal", "fast");

        private transient ValueState<Integer> count;
        private transient ListState<Integer> recentSpeeds;
        private transient MapState<String, Integer> bandCounts;

        @Override
        public void open(OpenContext openContext) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Integer.class));
            recentSpeeds = getRuntimeContext().getListState(new ListStateDescriptor<>("recent-speeds", Integer.class));
            bandCounts = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("band-counts", String.class, Integer.class));
        }

        @Override
        public void processElement(Reading reading, Context ctx, Collector<String> out) throws Exception {
            // ValueState: null nghĩa là key này chưa có state.
            Integer previous = count.value();
            int newCount = previous == null ? 1 : previous + 1;
            count.update(newCount);

            List<Integer> recent = new ArrayList<>();
            recentSpeeds.get().forEach(recent::add);
            recent.add(reading.speed);
            if (recent.size() > 3) {
                recent.remove(0);
            }
            recentSpeeds.update(recent);

            String band = reading.speed < 20 ? "slow" : reading.speed < 40 ? "normal" : "fast";
            Integer bandCount = bandCounts.get(band);
            bandCounts.put(band, bandCount == null ? 1 : bandCount + 1);

            Map<String, Integer> bands = new LinkedHashMap<>();
            for (String name : BANDS) {
                if (bandCounts.contains(name)) {
                    bands.put(name, bandCounts.get(name));
                }
            }
            out.collect(ctx.getCurrentKey() + " count=" + newCount + " recent=" + recent + " bands=" + bands);
        }
    }
}
