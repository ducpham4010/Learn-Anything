"""Bài 14: tìm bước gây nghẽn bằng metrics, và tác động của bundle."""
import argparse
import time

from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.datastream import MapFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.connectors.base import Sink
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.java_gateway import get_gateway


def paced_payload(env, records_per_second):
    """Đổi mỗi số thành payload khoảng 8 KiB, ngủ giữa hai record để giữ nhịp của cả job."""
    delay = env.get_parallelism() / records_per_second

    def build(number):
        time.sleep(delay)
        return f"{number}:" + "x" * 8_192
    return build


class SlowWork(MapFunction):
    def __init__(self, delay_ms):
        self.delay_ms = delay_ms

    def open(self, runtime_context: RuntimeContext):
        self.processed = runtime_context.get_metrics_group().counter("lab_processed")

    def map(self, payload):
        if self.delay_ms > 0:
            time.sleep(self.delay_ms / 1000)
        self.processed.inc()
        return payload


def discarding_sink():
    """PyFlink không có lớp bọc cho DiscardingSink, nên tạo đối tượng Java qua Py4J."""
    return Sink(get_gateway().jvm.org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=200)
    parser.add_argument("--delay-ms", type=int, default=20)
    parser.add_argument("--bundle", type=int, default=10)
    parser.add_argument("--execution-mode", choices=["process", "thread"], default="process")
    args = parser.parse_args()

    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", args.bundle)
    config.set_string("python.execution-mode", args.execution_mode)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    (env.from_source(NumberSequenceSource(0, 1_000_000_000), WatermarkStrategy.no_watermarks(), "Numbers")
        .map(paced_payload(env, args.rate), output_type=Types.STRING()).name("Paced payload")
        .map(SlowWork(args.delay_ms), output_type=Types.STRING()).start_new_chain().name("Simulated I/O")
        .sink_to(discarding_sink()).name("Discard result"))
    env.execute("Metrics and backpressure")


if __name__ == "__main__":
    main()
