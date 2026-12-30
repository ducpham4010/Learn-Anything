"""Bài 03: số slot, parallelism và slot sharing group."""
import argparse
import os
import time

from pyflink.common import Types, WatermarkStrategy
from pyflink.datastream import MapFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource


class SimulatedIo(MapFunction):
    """Giữ mỗi record delay_ms để mô phỏng một lời gọi I/O đồng bộ."""

    def __init__(self, delay_ms):
        self.delay_ms = delay_ms

    def open(self, runtime_context: RuntimeContext):
        self.worker = runtime_context.get_index_of_this_subtask()
        self.parallelism = runtime_context.get_number_of_parallel_subtasks()

    def map(self, number):
        time.sleep(self.delay_ms / 1000)
        return f"input={number} worker={self.worker} parallelism={self.parallelism} pid={os.getpid()}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=160)
    parser.add_argument("--delay-ms", type=int, default=75)
    parser.add_argument("--isolate", choices=["true", "false"], default="false")
    args = parser.parse_args()
    worker_group = "workers" if args.isolate == "true" else "default"

    env = StreamExecutionEnvironment.get_execution_environment()
    env.disable_operator_chaining()
    (env.from_source(NumberSequenceSource(0, args.records - 1), WatermarkStrategy.no_watermarks(), "Numbers")
        .slot_sharing_group("default")
        # Source subtask khởi động trước có thể nhận cả hai split. rebalance() chia vòng tròn
        # để mỗi map subtask luôn nhận số record như nhau.
        .rebalance()
        .map(SimulatedIo(args.delay_ms), output_type=Types.STRING()).name("Simulated I/O")
        .slot_sharing_group(worker_group)
        .print("work").name("Print results")
        .slot_sharing_group(worker_group))
    env.execute("Slots and parallelism")


if __name__ == "__main__":
    main()
