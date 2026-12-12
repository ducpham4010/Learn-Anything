package learn.flink.operators;

import java.time.Duration;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.ProcessJoinFunction;
import org.apache.flink.util.Collector;

import learn.flink.operators.WindowJoinDemo.Order;
import learn.flink.operators.WindowJoinDemo.Payment;

/**
 * Interval join: ghép order với payment cùng key khi
 * {@code order.timestamp + lowerBound <= payment.timestamp <= order.timestamp + upperBound}.
 * Không có window cố định, mỗi order tự có khoảng chờ riêng. Cần event time và hai KeyedStream.
 *
 * <p>{@code orders.keyBy(..).intervalJoin(payments.keyBy(..)).between(lower, upper).process(ProcessJoinFunction)}
 *
 * <p>Cùng dữ liệu với {@link WindowJoinDemo}: với khoảng [0 s, +10 s], o-2 cũng ghép được.
 *
 * <p>Chạy: {@code ./run.sh IntervalJoinDemo}
 */
public class IntervalJoinDemo {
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

        orders.keyBy(order -> order.orderId())
                .intervalJoin(payments.keyBy(payment -> payment.orderId()))
                .between(Duration.ZERO, Duration.ofSeconds(10))
                .process(new ProcessJoinFunction<Order, Payment, String>() {
                    @Override
                    public void processElement(Order order, Payment payment, Context ctx, Collector<String> out) {
                        out.collect(order.orderId() + " amount=" + order.amount() + " paid by " + payment.method()
                                + " sau " + (payment.timestamp() - order.timestamp()) + " ms");
                    }
                })
                .print("joined");

        env.execute("Interval join");
    }
}
