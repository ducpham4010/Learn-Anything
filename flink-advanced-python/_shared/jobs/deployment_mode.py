"""Bài 02: cùng một file Python chạy ở session mode và application mode.

Dòng [main] cho biết tiến trình JVM nào đã khởi động process Python chạy main(). Dòng mode> cho biết
TaskManager nào chạy record.
"""
import argparse
import os
import socket
import time

from pyflink.common import Configuration, Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource


def pace(env, records_per_second):
    """NumberSequenceSource phát nhanh hết mức có thể. Hàm này ngủ giữa hai record để giữ nhịp của cả job."""
    delay = env.get_parallelism() / records_per_second

    def wait(number):
        time.sleep(delay)
        return number
    return wait


def tag_with_task_manager(app):
    """Hàm trả về chạy trong Python worker cạnh TaskManager: gắn tên ứng dụng và địa chỉ container."""
    return lambda tick: f"app={app} tick={tick} taskmanager={host()}"


def host():
    name = socket.gethostname()
    return f"{name}/{socket.gethostbyname(name)}"


def parent_jvm():
    """Main class của JVM đã khởi động process Python này, đọc từ /proc của Linux."""
    with open(f"/proc/{os.getppid()}/cmdline") as cmdline:
        arguments = cmdline.read().split("\0")
    return next((a for a in arguments if a.startswith("org.apache.flink.")), "unknown")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", default="A")
    parser.add_argument("--records", type=int, default=1_000_000_000)
    parser.add_argument("--rate", type=float, default=1)
    args = parser.parse_args()

    print(f"[main] app={args.name} main() is running in Python pid {os.getpid()},"
          f" started by JVM {parent_jvm()} on host {host()}", flush=True)
    if args.rate <= 0:
        raise ValueError("--rate must be greater than 0")

    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    (env.from_source(NumberSequenceSource(0, args.records - 1), WatermarkStrategy.no_watermarks(), "Ticks")
        .map(pace(env, args.rate), output_type=Types.LONG()).name("Pace")
        .map(tag_with_task_manager(args.name), output_type=Types.STRING()).name("Tag with TaskManager")
        .print("mode").name("Print"))
    env.execute(f"Deployment mode / {args.name}")


if __name__ == "__main__":
    main()
