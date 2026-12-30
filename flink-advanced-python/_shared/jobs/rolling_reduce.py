"""Bài 10: rolling sum và rolling max theo từng xe."""
import argparse

from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["sum", "max"], default="sum")
    args = parser.parse_args()
    combine = max if args.mode == "max" else lambda previous, value: previous + value

    env = StreamExecutionEnvironment.get_execution_environment()
    (env.from_collection(
            [("bike-01", 10), ("bike-02", 7), ("bike-01", 2), ("bike-01", 18), ("bike-02", 6)],
            type_info=Types.TUPLE([Types.STRING(), Types.INT()]))
        .name("Five readings")
        .key_by(lambda reading: reading[0], key_type=Types.STRING())
        .reduce(lambda previous, reading: (previous[0], combine(previous[1], reading[1])))
        .name(f"Rolling {args.mode} per device")
        .print(args.mode))
    env.execute("Rolling reduce")


if __name__ == "__main__":
    main()
