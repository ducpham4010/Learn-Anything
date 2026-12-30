"""Bài 15 và 16: checkpoint, savepoint, rescale và operator UID."""
import argparse
import time

from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.datastream import KeyedProcessFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.datastream.state import ValueStateDescriptor


def pace(env, records_per_second):
    """NumberSequenceSource phát nhanh hết mức có thể. Hàm này ngủ giữa hai record để giữ nhịp của cả job."""
    delay = env.get_parallelism() / records_per_second

    def wait(number):
        time.sleep(delay)
        return number
    return wait


class CountReadings(KeyedProcessFunction):
    def open(self, runtime_context: RuntimeContext):
        self.subtask = runtime_context.get_index_of_this_subtask()
        self.count = runtime_context.get_state(ValueStateDescriptor("readings-per-device", Types.LONG()))

    def process_element(self, number, ctx: KeyedProcessFunction.Context):
        count = (self.count.value() or 0) + 1
        self.count.update(count)
        yield f"key={ctx.get_current_key()} input={number} count={count} subtask={self.subtask}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--checkpoint-ms", type=int, default=5_000)
    parser.add_argument("--rate", type=float, default=8)
    parser.add_argument("--state-uid", default="count-per-device")
    args = parser.parse_args()

    config = Configuration()
    # Checkpoint phải chờ bundle đang xử lý xong. Bundle 1 record giúp barrier đi qua ngay.
    config.set_integer("python.fn-execution.bundle.size", 1)
    config.set_string("restart-strategy.type", "fixed-delay")
    config.set_string("restart-strategy.fixed-delay.attempts", "10")
    config.set_string("restart-strategy.fixed-delay.delay", "2 s")

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.enable_checkpointing(args.checkpoint_ms)
    env.set_max_parallelism(128)
    (env.from_source(NumberSequenceSource(0, 1_000_000_000), WatermarkStrategy.no_watermarks(), "Sequence source")
        .uid("sequence")
        .map(pace(env, args.rate), output_type=Types.LONG()).name("Pace").uid("pace")
        .key_by(lambda number: f"bike-{number % 8}", key_type=Types.STRING())
        .process(CountReadings(), output_type=Types.STRING()).name("Count per device").uid(args.state_uid)
        .print("recovery").uid("recovery-output"))
    env.execute("Recovery lab: source progress and keyed state")


if __name__ == "__main__":
    main()
