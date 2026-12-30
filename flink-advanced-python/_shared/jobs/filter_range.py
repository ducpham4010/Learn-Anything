"""Bài 07: hai nhánh filter bù nhau từ cùng một source."""
import argparse

from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--min", type=int, default=0)
    parser.add_argument("--max", type=int, default=200)
    args = parser.parse_args()
    if args.min > args.max:
        raise ValueError("--min must be <= --max")

    env = StreamExecutionEnvironment.get_execution_environment()
    speeds = env.from_collection([10, -1, 0, 200, 201], type_info=Types.INT()).name("Speed samples")
    speeds.filter(lambda speed: args.min <= speed <= args.max).name("Accept range").print("accepted")
    speeds.filter(lambda speed: speed < args.min or speed > args.max).name("Reject range").print("rejected")
    env.execute("Filter and data quality")


if __name__ == "__main__":
    main()
