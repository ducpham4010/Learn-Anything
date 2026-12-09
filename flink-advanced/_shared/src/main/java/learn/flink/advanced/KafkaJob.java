package learn.flink.advanced;

import java.nio.charset.StandardCharsets;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerConfig;

public class KafkaJob {
    public static void main(String[] args) throws Exception {
        var options = ParameterTool.fromArgs(args);
        String brokers = options.get("brokers", "kafka:19092");
        String group = options.get("group", "advanced-reader");
        String inputTopic = options.get("input", "readings");
        String outputTopic = options.get("output", "results");
        String delivery = options.get("delivery", "at-least-once");
        long checkpointMs = options.getLong("checkpoint-ms", 5_000);

        OffsetsInitializer offsets = switch (options.get("start", "earliest")) {
            case "earliest" -> OffsetsInitializer.earliest();
            case "latest" -> OffsetsInitializer.latest();
            case "committed" -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
            default -> throw new IllegalArgumentException("Use --start earliest, latest or committed");
        };
        DeliveryGuarantee guarantee = switch (delivery) {
            case "at-least-once" -> DeliveryGuarantee.AT_LEAST_ONCE;
            case "exactly-once" -> DeliveryGuarantee.EXACTLY_ONCE;
            default -> throw new IllegalArgumentException("Use --delivery at-least-once or exactly-once");
        };

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(checkpointMs);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers).setTopics(inputTopic).setGroupId(group)
                .setStartingOffsets(offsets).setDeserializer(new WithKafkaPosition())
                .setProperty("enable.auto.commit", "false").build();

        var sink = KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
                        .setTopic(outputTopic)
                        .setKeySerializationSchema(record ->
                                record.substring(0, record.indexOf(',')).getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(new SimpleStringSchema()).build())
                .setDeliveryGuarantee(guarantee);
        if (guarantee == DeliveryGuarantee.EXACTLY_ONCE) {
            sink.setTransactionalIdPrefix(options.get("txn-prefix", "advanced-exactly-once"))
                    .setProperty(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "180000");
        }

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Read Kafka partition and offset")
                .uid("kafka-input")
                .sinkTo(sink.build()).name("Write Kafka result").uid("kafka-output");
        env.execute("Kafka source and sink / " + delivery);
    }

    public static class WithKafkaPosition implements KafkaRecordDeserializationSchema<String> {
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<String> out) {
            String value = record.value() == null ? "<tombstone>"
                    : new String(record.value(), StandardCharsets.UTF_8);
            out.collect("p=" + record.partition() + ",offset=" + record.offset() + "," + value);
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return Types.STRING;
        }
    }
}
