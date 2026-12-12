package learn.flink.operators;

import java.time.Duration;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;

/**
 * Window join: ghép cặp record của hai stream có cùng key và rơi vào cùng một window. Inner join:
 * record không có cặp trong window thì không sinh output.
 *
 * <p>{@code orders.join(payments).where(keyA).equalTo(keyB).window(assigner).apply(JoinFunction)}
 *
 * <p>Order o-2 lúc 3000 và payment của nó lúc 11000 nằm ở hai window 10 s khác nhau, nên không ghép được.
 * {@link IntervalJoinDemo} dùng khoảng thời gian tương đối thay vì window cố định và ghép được cặp này.
 *
 * <p>Chạy: {@code ./run.sh WindowJoinDemo}
 */
public class WindowJoinDemo {
    public record Order(String orderId, long timestamp, int amount) {
    }

    public record Payment(String orderId, long timestamp, String method) {
    }

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Order> orders = env.fromData(
                        new Order("o-1", 1000, 100),
                        new Order("o-2", 3000, 50),
                        new Order("o-3", 12000, 70))
                .assignTimestampsAndWatermarks(
                        PerRecordWatermarks.<Order>create(Duration.ZERO, (order, previous) -> order.timestamp()));
        DataStream<Payment> payments = env.fromData(
                        new Payment("o-1", 2000, "card"),
                        new Payment("o-2", 11000, "cash"),
                        new Payment("o-3", 13000, "card"))
                .assignTimestampsAndWatermarks(
                        PerRecordWatermarks.<Payment>create(Duration.ZERO, (payment, previous) -> payment.timestamp()));

        orders.join(payments)
                .where(order -> order.orderId())
                .equalTo(payment -> payment.orderId())
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                .apply((order, payment) -> order.orderId() + " amount=" + order.amount()
                        + " paid by " + payment.method()
                        + " (order t=" + order.timestamp() + ", payment t=" + payment.timestamp() + ")")
                .print("joined");

        env.execute("Window join");
    }
}
