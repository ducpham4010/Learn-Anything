# 13 · Kafka exactly-once và transaction visibility

Đọc [KafkaJob.java](../_shared/src/main/java/learn/flink/advanced/KafkaJob.java). Chế độ `EXACTLY_ONCE` dùng Kafka transaction. Checkpoint hoàn tất cho phép sink commit transaction. Kafka consumer với `read_committed` chỉ thấy dữ liệu đã commit, còn `read_uncommitted` có thể đọc record khi transaction đang mở. [Kafka Fault Tolerance](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/#fault-tolerance)

```bash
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

```bash
docker compose down
```
