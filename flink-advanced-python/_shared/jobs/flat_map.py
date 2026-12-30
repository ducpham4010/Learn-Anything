"""Bài 06: flat_map phát 0, 1 hoặc nhiều record cho mỗi input."""
from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment


def split_devices(batch):
    for token in batch.split("|"):
        device = token.strip()
        if device:
            yield device


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    (env.from_collection(["bike-01|bike-02", "", " bike-03 | |bike-04 "], type_info=Types.STRING())
        .name("Three batches")
        .flat_map(split_devices, output_type=Types.STRING()).name("Emit zero or more devices")
        .print("device"))
    env.execute("flat_map")


if __name__ == "__main__":
    main()
