package learn.flink.operators;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.apache.flink.api.common.functions.CoGroupFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.Collector;

import learn.flink.operators.WindowJoinDemo.Order;
import learn.flink.operators.WindowJoinDemo.Payment;

/**
 * {@code coGroup}: giống window join nhưng hàm nhận toàn bộ record của mỗi bên cho một key trong
 * một window, kể cả khi một bên rỗng. Dùng để viết outer join hoặc so khớp nhiều-nhiều.
 *
 * <p>{@code orders.coGroup(payments).where(..).equalTo(..).window(..).apply(CoGroupFunction)}
 *
 * <p>Chạy: {@code ./run.sh CoGroupDemo}
 */
public class CoGroupDemo {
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

        orders.coGroup(payments)
                .where(order -> order.orderId())
                .equalTo(payment -> payment.orderId())
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                .apply(new MatchOrders())
                .print("cogroup");

        env.execute("coGroup");
    }

    public static class MatchOrders implements CoGroupFunction<Order, Payment, String> {
        @Override
        public void coGroup(Iterable<Order> orders, Iterable<Payment> payments, Collector<String> out) {
            List<Payment> paid = new ArrayList<>();
            payments.forEach(paid::add);
            boolean hasOrder = false;
            for (Order order : orders) {
                hasOrder = true;
                out.collect(paid.isEmpty()
                        ? order.orderId() + " t=" + order.timestamp() + " chưa có payment trong window"
                        : order.orderId() + " t=" + order.timestamp() + " paid by " + paid.get(0).method());
            }
            if (!hasOrder) {
                for (Payment payment : paid) {
                    out.collect(payment.orderId() + " payment t=" + payment.timestamp() + " không có order trong window");
                }
            }
        }
    }
}
