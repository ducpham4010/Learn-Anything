"""Bài 11 và 12: event time, watermark, window và late data trên cùng một chuỗi event cố định."""
import argparse
import time

from pyflink.common import Configuration, Duration, Time, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import (AggregateFunction, KeyedProcessFunction, MapFunction, OutputTag,
                                ProcessWindowFunction, StreamExecutionEnvironment)
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.datastream.window import TumblingEventTimeWindows

EVENTS = [("bike-01", 1_000, 10), ("bike-01", 4_000, 20), ("bike-01", 12_500, 40),
          ("bike-01", 7_000, 30), ("bike-01", 18_000, 50), ("bike-01", 8_000, 99)]


class SlowArrival(MapFunction):
    """Phát event thứ index sau mỗi 500 ms, đủ lâu để Flink phát watermark định kỳ giữa hai event."""

    def map(self, index):
        time.sleep(0.5)
        return EVENTS[index]


def reading_type():
    """(device, timestamp ms, speed). Tạo mới mỗi lần, vì TypeInformation đã dùng ở client giữ một đối
    tượng Java và không pickle được nữa, trong khi OutputTag được gửi kèm hàm Python."""
    return Types.TUPLE([Types.STRING(), Types.LONG(), Types.INT()])


class EventTimestamp(TimestampAssigner):
    def extract_timestamp(self, reading, record_timestamp):
        return reading[1]


class WatermarkProbe(KeyedProcessFunction):
    def process_element(self, reading, ctx: KeyedProcessFunction.Context):
        yield f"event={ctx.timestamp()} watermarkBefore={ctx.timer_service().current_watermark()}"


class SpeedTotals(AggregateFunction):
    """Accumulator là (số reading, tổng tốc độ)."""

    def create_accumulator(self):
        return 0, 0

    def add(self, reading, totals):
        return totals[0] + 1, totals[1] + reading[2]

    def get_result(self, totals):
        return totals

    def merge(self, left, right):
        return left[0] + right[0], left[1] + right[1]


class FormatWindow(ProcessWindowFunction):
    def process(self, key, context: ProcessWindowFunction.Context, elements):
        count, total = next(iter(elements))
        window = context.window()
        yield f"key={key} start={window.start} end={window.end} count={count} sum={total} avg={total / count}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo", choices=["watermarks", "windows"], default="watermarks")
    parser.add_argument("--out-of-order-ms", type=int, default=2_000)
    parser.add_argument("--lateness-ms", type=int, default=0)
    args = parser.parse_args()
    if args.out_of_order_ms < 0 or args.lateness_ms < 0:
        raise ValueError("Watermark delay and allowed lateness must be non-negative")

    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.get_config().set_auto_watermark_interval(100)

    strategy = (WatermarkStrategy
                .for_bounded_out_of_orderness(Duration.of_millis(args.out_of_order_ms))
                .with_timestamp_assigner(EventTimestamp()))
    indexes = NumberSequenceSource(0, len(EVENTS) - 1)
    keyed = (env.from_source(indexes, WatermarkStrategy.no_watermarks(), "Event order")
             .map(SlowArrival(), output_type=reading_type()).name("Slow arrival")
             .assign_timestamps_and_watermarks(strategy)
             .key_by(lambda reading: reading[0], key_type=Types.STRING()))

    if args.demo == "watermarks":
        keyed.process(WatermarkProbe(), output_type=Types.STRING()).name("Watermark probe").print("watermark")
        env.execute("Event time and watermarks")
    else:
        too_late = OutputTag("too-late", reading_type())
        windows = (keyed.window(TumblingEventTimeWindows.of(Time.seconds(10)))
                   .allowed_lateness(args.lateness_ms)
                   .side_output_late_data(too_late)
                   .aggregate(SpeedTotals(), FormatWindow(),
                              accumulator_type=Types.TUPLE([Types.LONG(), Types.LONG()]),
                              output_type=Types.STRING())
                   .name("Average speed per 10 s window"))
        windows.print("window").name("Print windows")
        windows.get_side_output(too_late).print("too-late").name("Print too-late")
        env.execute("Event-time windows and late data")


if __name__ == "__main__":
    main()
