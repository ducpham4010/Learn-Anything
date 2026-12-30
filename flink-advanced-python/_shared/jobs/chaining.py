"""Bài 04: hai lớp operator chaining và đường đi của record giữa các subtask."""
import argparse

from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.datastream import MapFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource


class LabelOrigin(MapFunction):
    def open(self, runtime_context: RuntimeContext):
        self.subtask = runtime_context.get_index_of_this_subtask()

    def map(self, number):
        return f"input={number} origin={self.subtask}"


class LabelDestination(MapFunction):
    def open(self, runtime_context: RuntimeContext):
        self.subtask = runtime_context.get_index_of_this_subtask()

    def map(self, label):
        return f"{label} destination={self.subtask}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["chained", "python-unchained", "unchained", "shuffle"],
                        default="chained")
    args = parser.parse_args()

    config = Configuration()
    if args.mode in ("python-unchained", "unchained"):
        # Lớp 1: thôi gộp các hàm Python liền kề thành một operator.
        config.set_boolean("python.operator-chaining.enabled", False)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    if args.mode == "unchained":
        # Lớp 2: thôi ghép các operator liền kề vào chung một task thread của JVM.
        env.disable_operator_chaining()

    labeled = (env.from_source(NumberSequenceSource(0, 15), WatermarkStrategy.no_watermarks(), "Numbers")
               .map(LabelOrigin(), output_type=Types.STRING()).name("Origin label"))
    if args.mode == "shuffle":
        labeled = labeled.rebalance()
    labeled.map(LabelDestination(), output_type=Types.STRING()).name("Destination label").print("route")

    env.execute(f"Operator chaining and shuffle / {args.mode}")


if __name__ == "__main__":
    main()
