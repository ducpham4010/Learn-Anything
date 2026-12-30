"""Bài 05: map đổi mỗi dòng CSV thành một tuple có kiểu."""
import argparse

from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--factor", type=int, default=2)
    parser.add_argument("--typed", choices=["true", "false"], default="true")
    args = parser.parse_args()

    def parse(line):
        device, speed = line.split(",", 1)
        return device, int(speed) * args.factor

    # Không khai báo output_type thì Flink chuyển kết quả dưới dạng byte pickle.
    output_type = Types.TUPLE([Types.STRING(), Types.INT()]) if args.typed == "true" else None

    env = StreamExecutionEnvironment.get_execution_environment()
    (env.from_collection(["bike-01,10", "bike-02,20", "bike-03,0"], type_info=Types.STRING())
        .name("Three CSV lines")
        .map(parse, output_type=output_type).name("Map CSV to typed tuple")
        .print("mapped"))
    env.execute("DataStream and map")


if __name__ == "__main__":
    main()
