"""Bài 08: gộp hai DataStream cùng kiểu bằng union."""
from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment

READING = Types.TUPLE([Types.STRING(), Types.STRING(), Types.INT()])


def label_reading(region):
    """Trả về hàm map gắn tên vùng vào từng dòng CSV."""
    def label(line):
        device, speed = line.split(",", 1)
        return region, device, int(speed)
    return label


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    north = (env.from_collection(["bike-01,10", "bike-02,20"], type_info=Types.STRING()).name("North input")
             .map(label_reading("north"), output_type=READING).name("Normalize north"))
    south = (env.from_collection(["bike-01,10", "bike-03,30"], type_info=Types.STRING()).name("South input")
             .map(label_reading("south"), output_type=READING).name("Normalize south"))
    north.union(south).print("merged")
    env.execute("Union streams")


if __name__ == "__main__":
    main()
