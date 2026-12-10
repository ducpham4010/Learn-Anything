# 17 · Kafka exactly-once và transaction visibility

Cùng một record đã ghi vào Kafka, vì sao consumer A đọc được trước checkpoint còn consumer B phải chờ? Bài này đặt hai isolation levels cạnh nhau để nhìn thấy ranh giới giữa **ghi record** và **Kafka cho phép consumer đọc dữ liệu đã commit**. [Mã KafkaJob](../_shared/src/main/java/learn/flink/advanced/KafkaJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích Kafka sink exactly-once phối hợp với checkpoint qua transaction.
- So sánh những gì consumer `read_uncommitted` và `read_committed` nhìn thấy trước và sau checkpoint.
- Chọn transaction prefix và transaction timeout phù hợp.

## Checkpoint và Kafka transaction phối hợp thế nào?

Flink checkpoint lưu tiến độ source và operator state. Kafka sink đặt `DeliveryGuarantee.EXACTLY_ONCE` để dữ liệu đầu ra được ghi trong Kafka transaction. Khi checkpoint của đợt dữ liệu hoàn tất, connector có thể commit transaction. Nếu thất bại trước khi transaction được commit, replay từ snapshot có thể viết lại cùng input. Reader dùng `read_committed` không đọc record từ transaction bị hủy.

```mermaid
sequenceDiagram
    participant F as Flink Kafka sink
    participant K as Kafka results
    participant J as Checkpoint coordinator
    participant C as Kafka consumer
    F->>K: Ghi marker trong transaction mở
    C->>K: Đọc ở read_uncommitted
    K-->>C: Có thể thấy marker
    C->>K: Đọc ở read_committed
    K-->>C: Marker chưa hiển thị
    J-->>F: Checkpoint hoàn tất
    F->>K: Commit transaction
    C->>K: Đọc ở read_committed
    K-->>C: Thấy marker đã commit
```

| Thiết lập trong code | Vai trò |
| --- | --- |
| `env.enableCheckpointing(checkpointMs)` | Tạo các mốc nhất quán. Lab đặt 120.000 ms để đủ thời gian quan sát trước checkpoint định kỳ |
| `setDeliveryGuarantee(EXACTLY_ONCE)` | Khởi tạo cách ghi dựa trên transaction của Kafka connector |
| `setTransactionalIdPrefix(...)` | Tạo namespace cho transaction IDs. Các job đang chạy chung broker cần prefix riêng |
| `transaction.timeout.ms=180000` | Timeout producer của lab. Khi triển khai, phải tính khoảng cách giữa các lần commit, độ dài checkpoint, thời gian phục hồi và giới hạn broker |

Trần đọc của consumer `read_committed` còn có thể bị giữ bởi một transaction mở sớm hơn trong cùng partition. Console consumer `read_uncommitted` cũng có thể thấy record thuộc transaction sau đó bị abort. Dùng marker mới để phép đo bám đúng lượt thử. [Kafka Sink Fault Tolerance](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/#fault-tolerance)

## Job này trên runtime

```text
Source: Read Kafka partition and offset -> Write Kafka result: Writer -> Write Kafka result: Committer
```

Với p=1, job có một vertex, một subtask và một slot. **Writer** ghi record vào một Kafka transaction đang mở. Khi checkpoint hoàn tất, **Committer** commit transaction đó. Vì hai operator chain với nhau, cả hai chạy trên cùng thread với source. Với `--delivery at-least-once`, đồ thị vẫn như vậy, nhưng Writer ghi ngoài transaction.

## Thực hành

```bash
cd flink-advanced/17-kafka-exactly-once
docker compose build jobmanager
docker compose up -d --no-build
docker compose ps -a
```

Đợi `topics` báo **Exited (0)** và worker xuất hiện trong UI. Bài có Kafka volume riêng. Dùng một payload mới cho mỗi lượt thử, chẳng hạn `tx-probe-01`.

```bash
kafka_cli() {
  local tool="$1"
  shift
  docker compose exec -T kafka "/opt/kafka/bin/kafka-${tool}.sh" --bootstrap-server kafka:19092 "$@"
}

bash ../_shared/flink-job.sh run KafkaJob 1 \
  --delivery exactly-once --group transactions-lab --txn-prefix advanced-tx-lab \
  --checkpoint-ms 120000
```

Đợi **RUNNING** và lưu JobID. Gửi record và chạy liền hai consumer để lấy kết quả **trước checkpoint định kỳ đầu tiên**. Hai consumer sẽ tự dừng sau khoảng idle timeout.

```bash
printf '%s\n' 'tx-probe-01' | kafka_cli console-producer --topic readings
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 4000 \
  --consumer-property isolation.level=read_uncommitted
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 4000 \
  --consumer-property isolation.level=read_committed
```

| Trạng thái record mới | `read_uncommitted` | `read_committed` |
| --- | --- | --- |
| Transaction mở trước checkpoint | Thấy `tx-probe-01` | Chưa thấy `tx-probe-01` |
| Checkpoint hoàn tất và Kafka transaction commit | Thấy `tx-probe-01` | Thấy `tx-probe-01` |

Trigger checkpoint thủ công rồi đọc lại ở chế độ `read_committed`. Kiểm tra tab **Checkpoints** nếu record đã xuất hiện ngay ở lần đọc ban đầu, vì checkpoint định kỳ có thể đã chạy trong lúc chuẩn bị.

```bash
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-job.sh checkpoint "$JOB_ID"
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 4000 \
  --consumer-property isolation.level=read_committed
```

**Tự làm.** Cancel job, tạo topic output mới bằng `kafka_cli topics --create --topic results-alo --partitions 3 --replication-factor 1`, rồi chạy `--delivery at-least-once --output results-alo --checkpoint-ms 120000 --start latest`. Đợi source nhận partition rồi gửi marker mới. Cả hai consumer isolation levels có thể đọc marker mà chưa cần checkpoint vì output của lần này được ghi ngoài transaction. Khi job hồi phục từ một snapshot cũ, record đã ghi trong khoảng chưa checkpoint có thể được xử lý lại.

Lúc triển khai nhiều job trên một cluster, mỗi job exactly-once đang chạy cần prefix riêng. Đặt transaction timeout dựa trên checkpoint interval, thời gian checkpoint và thời gian phục hồi, đồng thời giữ trong giới hạn broker. Lab minh họa việc nhìn thấy dữ liệu theo transaction qua Kafka sink.

## Khi kết quả khác dự đoán

| Quan sát | Kiểm tra |
| --- | --- |
| Cả hai consumer đều thấy marker ở lượt đầu | Kiểm tra checkpoint định kỳ có hoàn tất, marker có trùng lượt trước hoặc job có đang chạy `AT_LEAST_ONCE` |
| Cả hai chưa thấy marker | Kiểm tra job và source đã nhận partition, topic `readings` có marker và Kafka sink có lỗi |
| `read_uncommitted` thấy marker nhưng `read_committed` vẫn chưa thấy sau lệnh checkpoint | Kiểm tra checkpoint `COMPLETED`, đợi commit Kafka hoàn tất rồi đọc lại. Xem log transaction nếu vẫn chưa có |
| Lượt `AT_LEAST_ONCE` thấy marker ở cả hai consumer trước checkpoint | Output được ghi ngoài transaction trong chế độ đó. Vẫn có khả năng replay và ghi lặp khi Flink phục hồi |

**Tự kiểm tra.** Nếu producer gửi hai input trùng payload, exactly-once vẫn có thể cho hai output tương ứng với hai offsets riêng. Bài đo transaction visibility, còn dedup theo nghiệp vụ cần một khóa nhận diện record và quy tắc riêng. [Bài 13 · Kafka offsets](../13-kafka-offsets/README.md) · [Bài 15 · Checkpoint](../15-checkpoints/README.md)

## Kết thúc lab

```bash
docker compose down
```
