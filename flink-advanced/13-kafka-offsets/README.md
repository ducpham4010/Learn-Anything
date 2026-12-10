# 13 · Kafka partition, offset và consumer group

Bài này theo dõi một record từ Kafka đến Flink và trở lại Kafka. Hai thí nghiệm chính là **job mới đọc tiếp bằng committed offset** và **bốn source subtasks đọc một topic ba partitions**. [Mã KafkaJob](../_shared/src/main/java/learn/flink/advanced/KafkaJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Phân biệt offset của record, offset đã commit của consumer group và vị trí đọc trong snapshot.
- Cho job mới đọc tiếp từ committed offset.
- Giải thích vì sao số source subtask có dữ liệu không vượt quá số partition.

## Ba loại vị trí dễ bị nhầm

| Khái niệm | Nơi xem | Ví dụ |
| --- | --- | --- |
| Partition và offset của record | Value do `WithKafkaPosition` tạo từ `ConsumerRecord` | `p=1,offset=2,third` nghĩa là record `third` nằm ở offset 2 của partition 1 bên input |
| Offset đã commit của consumer group | `kafka-consumer-groups.sh --describe` | `CURRENT-OFFSET=3` trên partition 1 nghĩa là vị trí tiếp theo đã commit là 3 |
| Vị trí source lưu trong snapshot Flink | Checkpoint/savepoint của job | Khi restore, Flink khôi phục split và vị trí đọc từ snapshot đó |

Mỗi partition có một dãy offsets riêng. Producer trong bài gửi ba giá trị có cùng key `bike-01` nên chúng vào cùng partition theo partitioner mặc định. `KafkaSource` chuyển từng partition thành split và phân công cho reader subtasks. Giá trị đầu ra chứa **partition của input**. Kafka sink tạo key đầu ra `p=<partition>`, còn Kafka chọn partition của topic `results` theo key đó. [Flink Kafka Source](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)

```mermaid
flowchart TD
    K["Topic readings với 3 partitions"] --> S["KafkaSource chia partition splits"]
    S --> T["Source reader tạo value có offset"]
    T --> O["KafkaSink ghi topic results"]
    T --> C["Snapshot lưu vị trí từng split"]
    C --> R["Restore đọc vị trí từ snapshot"]
    C --> G["Commit offset để theo dõi group"]
    G --> F["Job mới có thể đọc committed offset"]
```

### Code chọn vị trí khởi đầu ở đâu?

`setStartingOffsets(...)` nhận kết quả từ `--start`. `earliest` bắt đầu ở offset sớm nhất còn trong broker, có thể lớn hơn 0 sau retention. `committed` lấy vị trí của `--group` khi khởi tạo job mới. Bài tắt Kafka auto-commit và bật checkpoint để KafkaSource commit tiến độ khi checkpoint hoàn tất. Lệnh cancel rồi submit lại trong bài minh họa **job mới từ offset Kafka**, còn bài 11 minh họa quá trình restore state của job từ snapshot. [Bài 15 · Checkpoint](../15-checkpoints/README.md)

## Job này trên runtime

Với p=2, job chỉ có **một vertex**, vì Kafka sink v2 gồm hai operator Writer và Committer, cả hai chain với source:

```text
Source: Read Kafka partition and offset -> Write Kafka result: Writer -> Write Kafka result: Committer
```

| Parallelism | Subtask | Slot | Partition mỗi source subtask đọc |
| ---: | ---: | ---: | --- |
| 2 | 2 | 2 | 3 partition chia cho 2 reader: một reader 2 partition, reader kia 1 |
| 4 | 4 | 4 | 3 partition chia cho 4 reader: tối đa 3 reader có dữ liệu, ít nhất 1 reader rảnh |

Mỗi Kafka partition là một **split**. Source enumerator chạy trong JobManager và giao split cho các source reader chạy trên TaskManager.

## Thực hành

```bash
cd flink-advanced/13-kafka-offsets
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

## Kiểm chứng từ output và consumer group

Với topic sạch, ba output có cùng trường `p=...` và offsets `0, 1, 2` của partition đó. Nếu đã chạy trước đó, offsets vẫn tăng theo partition, với điểm bắt đầu tùy dữ liệu đã có. Sau checkpoint, nhìn hàng của partition đó trong group và so `CURRENT-OFFSET` với `LOG-END-OFFSET`. Nếu current offset còn đi sau dù record đã xuất hiện ở `results`, đợi source commit và kiểm tra lại trước khi cancel.

**Tự kiểm tra.** Consumer mở với `--from-beginning` đọc lại ba dòng cũ. Kiểm tra số lần payload thực sự được ghi bằng các dòng trong topic `results` và metadata `p=...,offset=...`, thay vì đếm số lần terminal đã hiển thị. Khi p=4, xác nhận đã gửi vào cả ba partitions trước khi kết luận từ chênh lệch `numRecordsOut` giữa các subtasks.

## Kết thúc lab

```bash
docker compose down
```
