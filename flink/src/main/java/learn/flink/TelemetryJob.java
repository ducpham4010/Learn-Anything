package learn.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class TelemetryJob {
    private static final OutputTag<TelemetryEvent> LATE_READINGS =
            new OutputTag<TelemetryEvent>("late-readings") {};

    public static void main(String[] args) throws Exception {
        ParameterTool parameters = ParameterTool.fromArgs(args);
        String brokers = parameters.get("brokers", "kafka:19092");
        String inputTopic = parameters.get("input-topic", "telemetry-input");
        String outputTopic = parameters.get("output-topic", "telemetry-output");
        String groupId = parameters.get("group-id", "flink-telemetry-lab");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(5_000);
        env.setMaxParallelism(128);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setProperty("enable.auto.commit", "false")
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka input")
                .uid("kafka-input");

        DataStream<TelemetryEvent> readings = raw
                .map(String::trim).name("Trim batch").uid("trim-batch")
                .flatMap(new ParseBatch()).name("Split and parse batch").uid("parse-batch")
                .filter(reading -> reading.speed >= 0 && reading.speed <= 200)
                .name("Filter speed").uid("filter-speed")
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<TelemetryEvent>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                                .withTimestampAssigner((reading, previousTimestamp) -> reading.timestampMillis)
                                .withIdleness(Duration.ofSeconds(3)))
                .name("Assign event time").uid("assign-event-time");

        KeyedStream<TelemetryEvent, String> byDevice = readings.keyBy(reading -> reading.deviceId);

        DataStream<String> runningCounts = byDevice
                .process(new CountByDevice()).name("Count by device").uid("count-by-device");

        SingleOutputStreamOperator<String> windowResults = byDevice
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                .sideOutputLateData(LATE_READINGS)
                .aggregate(new SpeedTotals(), new FormatWindow())
                .name("10-second speed window").uid("speed-window");

        DataStream<String> lateReadings = windowResults.getSideOutput(LATE_READINGS)
                .map(reading -> reading.deviceId + ",late," + reading.timestampMillis + "," + reading.speed)
                .name("Format late readings").uid("format-late");

        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
                        .setTopic(outputTopic)
                        .setKeySerializationSchema(record ->
                                record.substring(0, record.indexOf(',')).getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        runningCounts.union(windowResults, lateReadings)
                .sinkTo(sink).name("Kafka output").uid("kafka-output");

        env.execute("Telemetry DataStream Lab");
    }

    public static class ParseBatch extends RichFlatMapFunction<String, TelemetryEvent> {
        private transient Counter malformedReadings;

        @Override
        public void open(OpenContext context) {
            malformedReadings = getRuntimeContext().getMetricGroup().counter("malformed_readings");
        }

        @Override
        public void flatMap(String batch, Collector<TelemetryEvent> out) {
            for (String reading : batch.split("\\|", -1)) {
                TelemetryEvent event;
                try {
                    event = TelemetryEvent.parse(reading);
                } catch (IllegalArgumentException invalidReading) {
                    malformedReadings.inc();
                    continue;
                }
                out.collect(event);
            }
        }
    }

    public static class CountByDevice extends KeyedProcessFunction<String, TelemetryEvent, String> {
        private transient ValueState<Long> eventCount;
        private transient Counter processedReadings;

        @Override
        public void open(OpenContext context) {
            eventCount = getRuntimeContext().getState(new ValueStateDescriptor<>("event-count", Long.class));
            processedReadings = getRuntimeContext().getMetricGroup().counter("processed_readings");
        }

        @Override
        public void processElement(TelemetryEvent reading, Context context, Collector<String> out)
                throws Exception {
            Long previousCount = eventCount.value();
            long nextCount = previousCount == null ? 1 : previousCount + 1;
            eventCount.update(nextCount);
            processedReadings.inc();
            out.collect(reading.deviceId + ",count," + nextCount + "," + reading.timestampMillis);
        }
    }

    public static class SpeedTotals
            implements AggregateFunction<TelemetryEvent, Tuple2<Long, Long>, Tuple2<Long, Long>> {
        @Override
        public Tuple2<Long, Long> createAccumulator() {
            return Tuple2.of(0L, 0L);
        }

        @Override
        public Tuple2<Long, Long> add(TelemetryEvent reading, Tuple2<Long, Long> totals) {
            return Tuple2.of(totals.f0 + 1, totals.f1 + reading.speed);
        }

        @Override
        public Tuple2<Long, Long> getResult(Tuple2<Long, Long> totals) {
            return totals;
        }

        @Override
        public Tuple2<Long, Long> merge(Tuple2<Long, Long> left, Tuple2<Long, Long> right) {
            return Tuple2.of(left.f0 + right.f0, left.f1 + right.f1);
        }
    }

    public static class FormatWindow
            extends ProcessWindowFunction<Tuple2<Long, Long>, String, String, TimeWindow> {
        @Override
        public void process(
                String deviceId,
                Context context,
                Iterable<Tuple2<Long, Long>> values,
                Collector<String> out) {
            Tuple2<Long, Long> totals = values.iterator().next();
            TimeWindow window = context.window();
            double average = (double) totals.f1 / totals.f0;
            out.collect(deviceId + ",window," + window.getStart() + "," + window.getEnd()
                    + "," + totals.f0 + "," + average);
        }
    }
}
