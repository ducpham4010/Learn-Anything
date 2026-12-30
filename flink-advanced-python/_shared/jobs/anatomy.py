"""Bài 01: ánh xạ từng dòng DataStream API sang operator, task, subtask, slot, thread và process Python.

Mỗi record ghi lại tên task, PID của Python worker và IP của TaskManager ở hai phía của key_by, nên log
cho biết record đã đi qua subtask nào, trong process nào.
"""
import argparse
import os
import socket
import time

from pyflink.common import Configuration, Row, Types, WatermarkStrategy
from pyflink.datastream import KeyedProcessFunction, MapFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.datastream.state import ValueStateDescriptor

READING = Types.ROW_NAMED(
    ["device", "input", "speed", "before_key_by"],
    [Types.STRING(), Types.LONG(), Types.INT(), Types.STRING()])


def pace(env, records_per_second):
    """NumberSequenceSource phát nhanh hết mức có thể. Hàm này ngủ giữa hai record để giữ nhịp của cả job."""
    delay = env.get_parallelism() / records_per_second

    def wait(number):
        time.sleep(delay)
        return number
    return wait


class ToReading(MapFunction):
    """Chạy trong task phía trước key_by."""

    def open(self, runtime_context: RuntimeContext):
        self.where = where(runtime_context)

    def map(self, number):
        speed = -1 if number % 5 == 4 else number % 5 * 10
        return Row(device=f"bike-{number % 3}", input=number, speed=speed, before_key_by=self.where)


class CountPerDevice(KeyedProcessFunction):
    """Chạy trong task phía sau key_by. Mỗi key có một bộ đếm riêng trong keyed state."""

    def open(self, runtime_context: RuntimeContext):
        self.where = where(runtime_context)
        self.count = runtime_context.get_state(ValueStateDescriptor("valid-readings", Types.LONG()))

    def process_element(self, reading, ctx: KeyedProcessFunction.Context):
        count = (self.count.value() or 0) + 1
        self.count.update(count)
        yield (f"key={reading.device} input={reading.input} speed={reading.speed} count={count}"
               f" | before key_by: {reading.before_key_by} | after key_by: {self.where}")


def where(runtime_context):
    """Tên task kèm chỉ số subtask, PID của Python worker và IP của TaskManager."""
    return (f"[{runtime_context.get_task_name_with_subtasks()}] pid={os.getpid()}"
            f" @ {socket.gethostbyname(socket.gethostname())}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=1000)
    parser.add_argument("--rate", type=float, default=2)
    parser.add_argument("--chaining", choices=["true", "false"], default="true")
    args = parser.parse_args()

    config = Configuration()
    # Gửi từng record sang Python worker ngay. Mặc định Flink gom tới 1000 record. Xem bài 14.
    config.set_integer("python.fn-execution.bundle.size", 1)
    # Có hai lớp chaining: của Python và của JVM. Tắt cả hai khi --chaining false.
    config.set_boolean("python.operator-chaining.enabled", args.chaining == "true")

    # [0] main() chạy trong một process Python ở client, điều khiển JVM qua Py4J. Chưa xử lý record nào.
    env = StreamExecutionEnvironment.get_execution_environment(config)
    if args.chaining == "false":
        env.disable_operator_chaining()

    numbers = NumberSequenceSource(0, args.records - 1)
    (env.from_source(numbers, WatermarkStrategy.no_watermarks(), "Numbers")                     # [1] source, chạy trong JVM
        .map(pace(env, args.rate), output_type=Types.LONG()).name("Pace")                       # [2] map giữ nhịp
        .map(ToReading(), output_type=READING).name("To reading")                               # [3] map
        .filter(lambda reading: reading.speed >= 0).name("Drop negative")                       # [4] filter
        .key_by(lambda reading: reading.device, key_type=Types.STRING())                        # [5] tính key rồi chia record
        .process(CountPerDevice(), output_type=Types.STRING()).name("Count per device")         # [6] keyed process
        .print("anatomy").name("Print"))                                                        # [7] sink, chạy trong JVM

    # [8] Gộp các bước Python liền kề, dựng StreamGraph và nộp cho JobManager.
    env.execute("Cluster anatomy")


if __name__ == "__main__":
    main()
