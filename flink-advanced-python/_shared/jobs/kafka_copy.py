"""Bài 13 và 17: đọc topic readings kèm partition và offset, rồi ghi sang topic results."""
import argparse

from pyflink.common import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema, KafkaSink
from pyflink.table import StreamTableEnvironment

STARTUP_MODE = {"earliest": "earliest-offset", "latest": "latest-offset", "committed": "group-offsets"}
GUARANTEE = {"at-least-once": DeliveryGuarantee.AT_LEAST_ONCE, "exactly-once": DeliveryGuarantee.EXACTLY_ONCE}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--brokers", default="kafka:19092")
    parser.add_argument("--group", default="advanced-reader")
    parser.add_argument("--input", default="readings")
    parser.add_argument("--output", default="results")
    parser.add_argument("--start", choices=STARTUP_MODE, default="earliest")
    parser.add_argument("--delivery", choices=GUARANTEE, default="at-least-once")
    parser.add_argument("--txn-prefix", default="advanced-exactly-once")
    parser.add_argument("--checkpoint-ms", type=int, default=5_000)
    args = parser.parse_args()

    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(args.checkpoint_ms)

    # KafkaSource của PyFlink chỉ trả về value. Muốn có partition và offset thì khai báo nguồn bằng
    # Table API với cột METADATA, rồi đổi bảng thành DataStream.
    tables = StreamTableEnvironment.create(env)
    tables.execute_sql(f"""
        CREATE TABLE readings (
            `partition` INT METADATA VIRTUAL,
            `offset` BIGINT METADATA VIRTUAL,
            `value` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{args.input}',
            'properties.bootstrap.servers' = '{args.brokers}',
            'properties.group.id' = '{args.group}',
            'properties.auto.offset.reset' = 'earliest',
            'scan.startup.mode' = '{STARTUP_MODE[args.start]}',
            'format' = 'raw'
        )""")
    records = tables.to_data_stream(tables.from_path("readings"))

    sink = (KafkaSink.builder()
            .set_bootstrap_servers(args.brokers)
            .set_record_serializer(
                KafkaRecordSerializationSchema.builder()
                .set_topic(args.output)
                .set_value_serialization_schema(SimpleStringSchema())
                .build())
            .set_delivery_guarantee(GUARANTEE[args.delivery]))
    if args.delivery == "exactly-once":
        sink = (sink.set_transactional_id_prefix(args.txn_prefix)
                .set_property("transaction.timeout.ms", "180000"))

    (records
        .map(lambda row: f"p={row[0]},offset={row[1]},{row[2]}", output_type=Types.STRING())
        .name("Format partition and offset")
        .sink_to(sink.build()).name("Write Kafka result"))
    env.execute(f"Kafka source and sink / {args.delivery}")


if __name__ == "__main__":
    main()
