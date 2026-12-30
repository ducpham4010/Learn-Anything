"""Bài 09: key_by, ValueState và processing-time timer."""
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


class CountAndNotify(KeyedProcessFunction):
    def open(self, runtime_context: RuntimeContext):
        self.subtask = runtime_context.get_index_of_this_subtask()
        self.count = runtime_context.get_state(ValueStateDescriptor("count", Types.LONG()))

    def process_element(self, number, ctx: KeyedProcessFunction.Context):
        previous = self.count.value()
        count = 1 if previous is None else previous + 1
        self.count.update(count)
        if previous is None:
            timers = ctx.timer_service()
            timers.register_processing_time_timer(timers.current_processing_time() + 150)
        yield f"key={ctx.get_current_key()} input={number} count={count} subtask={self.subtask}"

    def on_timer(self, timestamp, ctx: KeyedProcessFunction.OnTimerContext):
        yield f"timer key={ctx.get_current_key()} count={self.count.value()}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skew", choices=["true", "false"], default="false")
    args = parser.parse_args()
    skew = args.skew == "true"

    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    (env.from_source(NumberSequenceSource(0, 23), WatermarkStrategy.no_watermarks(), "Numbers")
        .map(pace(env, 12), output_type=Types.LONG()).name("Pace")
        .key_by(lambda n: f"bike-{0 if skew and n % 4 != 0 else n % 7}", key_type=Types.STRING())
        .process(CountAndNotify(), output_type=Types.STRING()).name("Per-key count and first-reading timer")
        .print("state"))
    env.execute("key_by, keyed state and timers")


if __name__ == "__main__":
    main()
