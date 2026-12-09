# 09 · Kafka partition, offset và consumer group

Đọc [KafkaJob.java](../_shared/src/main/java/learn/flink/advanced/KafkaJob.java). Job dùng `KafkaRecordDeserializationSchema` lấy partition và offset từ `ConsumerRecord`. Mỗi output có dạng `p=<partition>,offset=<offset>,<payload>`, Kafka output key là `p=<partition>` của record đầu vào. [Flink Kafka Connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
docker compose ps -a
```

Đợi `topics` về **Exited (0)** và UI có hai slots. Hai topic `readings` và `results` đều có ba partitions. Các container gọi broker bằng `kafka:19092`.

```bash
kafka_cli() {
  local tool="$1"
  shift
  docker compose exec -T kafka "/opt/kafka/bin/kafka-${tool}.sh" --bootstrap-server kafka:19092 "$@"
}

kafka_cli topics --describe --topic readings
bash ../_shared/flink-job.sh run KafkaJob 2 --group offsets-lab --start earliest
```

Lưu JobID, đợi job **RUNNING**, rồi gửi ba records cùng Kafka key. Dùng các consumer có timeout để quan sát output và quay lại terminal.

```bash
printf '%s\n' 'bike-01:first' 'bike-01:second' 'bike-01:third' | \
  kafka_cli console-producer --topic readings --property parse.key=true --property key.separator=:
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 4000
```

Ba record cùng key vào cùng partition. Output chứa ba offsets tăng dần trên partition đó. Gửi nhiều Kafka key khác nhau nếu muốn thấy source subtasks chia partitions. Kiểm tra đầu vào thật bằng `--property print.partition=true --property print.key=true` ở console consumer của `readings`.

## Đọc tiếp từ committed offset

Sau khi đã thấy kết quả Kafka, trigger một checkpoint và xem group. Đợi `CURRENT-OFFSET` của partition có dữ liệu bằng `LOG-END-OFFSET` để chắc chắn bước commit Kafka đã diễn ra.

```bash
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-job.sh checkpoint "$JOB_ID"
kafka_cli consumer-groups --describe --group offsets-lab
bash ../_shared/flink-job.sh cancel "$JOB_ID"
bash ../_shared/flink-job.sh run KafkaJob 2 --group offsets-lab --start committed
```

Đợi job mới **RUNNING**. Khởi động consumer đầu ra theo kiểu tail trong terminal khác, rồi gửi thêm `bike-01:fourth` bằng producer ở trên. Job mới đọc từ committed offset và chỉ xử lý record mới. Có thể mở lại consumer với `--from-beginning` và kiểm tra topic kết quả chỉ có một dòng cho từng payload trong lượt thử sạch. Consumer chạy `--from-beginning` tự replay topic kết quả, nên đọc lại dòng cũ từ consumer là bình thường.

| Cách khởi động source | Offset khởi đầu |
| --- | --- |
| Job mới, `--start earliest` | Offset sớm nhất còn lưu |
| Job mới, `--start latest` | Cuối log khi source khởi tạo offset |
| Job mới, `--start committed` | Offset đã commit của group, fallback về earliest nếu group chưa có offset cho partition |
| Restore từ checkpoint/savepoint | Offset của các split nằm trong snapshot |

## So source parallelism với số partition

Cancel job đang chạy bằng JobID mới. Sau đó thêm một TaskManager và đợi UI báo bốn slots.

```bash
JOB_ID='thay-bang-job-id-moi'
bash ../_shared/flink-job.sh cancel "$JOB_ID"
FLINK_SLOTS=2 docker compose up -d --no-build --no-deps --scale taskmanager=2 taskmanager
bash ../_shared/flink-job.sh run KafkaJob 4 --group offsets-scale-lab --start earliest
```

Mở source vertex trong UI và so `numRecordsOut` trên bốn subtasks. Nạp thêm nhiều keys, rồi kiểm tra bằng consumer của topic `readings` với `--property print.partition=true`. Khi cả ba partitions đều có dữ liệu, tối đa ba source subtasks sẽ phát records. Lần này dùng group mới và `earliest` để chủ động replay dữ liệu mẫu, nên topic output có thêm các kết quả từ lượt replay.

```bash
docker compose down
```
