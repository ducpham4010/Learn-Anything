# 17 · Kafka exactly-once và transaction visibility

Cùng một record đã ghi vào Kafka, vì sao consumer A đọc được trước checkpoint còn consumer B phải chờ? Bài này đặt hai isolation level cạnh nhau để nhìn thấy ranh giới giữa **ghi record** và **cho phép consumer đọc record đã commit**. [Mã kafka_copy.py](../_shared/jobs/kafka_copy.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích Kafka sink exactly-once phối hợp với checkpoint qua transaction.
- So sánh những gì consumer `read_uncommitted` và `read_committed` thấy trước và sau checkpoint.
- Chọn transaction prefix và transaction timeout phù hợp.

**Nên làm trước:** [Bài 13 · Kafka offsets](../13-kafka-offsets/README.md) và [bài 15 · Checkpoint](../15-checkpoints/README.md).

> Bài này dùng `flink-sql-connector-kafka` 5.1.0-2.3 trên Flink 2.4.0, một tổ hợp chưa được hỗ trợ chính thức. [Chi tiết phiên bản](../README.md#phiên-bản)

## Checkpoint và Kafka transaction phối hợp thế nào?

Với `DeliveryGuarantee.EXACTLY_ONCE`, sink ghi record vào một Kafka transaction đang mở. Khi checkpoint hoàn tất, sink commit transaction đó. Nếu job lỗi trước khi commit, transaction bị hủy, và Flink đọc lại input từ checkpoint rồi ghi lại trong transaction mới. Consumer `read_committed` không bao giờ thấy bản bị hủy.

```mermaid
sequenceDiagram
    participant F as Kafka sink trong Flink
    participant K as Topic results
    participant J as JobManager
    participant C as Consumer
    F->>K: Ghi tx-probe-01 trong transaction đang mở
    C->>K: Đọc với read_uncommitted
    K-->>C: Thấy tx-probe-01
    C->>K: Đọc với read_committed
    K-->>C: Chưa thấy
    J-->>F: Checkpoint hoàn tất
    F->>K: Commit transaction
    C->>K: Đọc với read_committed
    K-->>C: Thấy tx-probe-01
```

| Thiết lập trong code | Vai trò |
| --- | --- |
| `env.enable_checkpointing(args.checkpoint_ms)` | Quyết định nhịp commit. Lab đặt 120.000 ms để đủ thời gian quan sát |
| `set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)` | Ghi trong transaction |
| `set_transactional_id_prefix(args.txn_prefix)` | Tên định danh các transaction. Mỗi job chạy trên cùng broker cần prefix riêng, nếu không chúng hủy transaction của nhau |
| `transaction.timeout.ms=180000` | Broker hủy transaction mở quá lâu. Phải lớn hơn khoảng cách checkpoint cộng thời gian phục hồi, và không vượt `transaction.max.timeout.ms` của broker |

Hệ quả cần nhớ: với `read_committed`, **độ trễ đầu ra ít nhất bằng khoảng cách checkpoint**. [Fault Tolerance của Kafka sink](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/datastream/kafka/#fault-tolerance)

## Job này trên runtime

Đồ thị giống bài 13, một vertex. Hai operator cuối là hai nửa của sink:

```text
... -> Format partition and offset -> Write Kafka result: Writer -> Write Kafka result: Committer
```

**Writer** ghi vào transaction đang mở. **Committer** commit khi checkpoint hoàn tất. Cả hai chạy trong JVM, code Python không tham gia vào transaction. Với `--delivery at-least-once`, đồ thị vẫn vậy nhưng Writer ghi ngoài transaction.

## Thực hành

### A. Exactly-once

```bash
cd flink-advanced-python/17-kafka-exactly-once
docker compose build jobmanager
docker compose up -d --no-build
docker compose ps -a
```

Đợi `topics` báo **Exited (0)** và UI có slot. Khai báo hàm rồi submit:

```bash
kafka_cli() {
  local tool="$1"
  shift
  docker compose exec -T kafka "/opt/kafka/bin/kafka-${tool}.sh" --bootstrap-server kafka:19092 "$@"
}

bash ../_shared/flink-job.sh run kafka_copy 1 \
  --delivery exactly-once --group transactions-lab --txn-prefix advanced-tx-lab \
  --checkpoint-ms 120000
```

Lưu JobID. **Đợi khoảng 15 giây sau khi job RUNNING rồi mới gửi record.** Trong các lần chạy thử, luôn có hai checkpoint hoàn tất trong vài giây đầu, sau đó mới theo nhịp 120 giây. Nếu gửi record quá sớm, transaction có thể được commit ngay và bạn không thấy khác biệt. Xem tab **Checkpoints** để biết mốc gần nhất.

Gửi record và chạy liền hai consumer:

```bash
echo 'tx-probe-01' | kafka_cli console-producer --topic readings
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 8000 \
  --consumer-property isolation.level=read_uncommitted
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 8000 \
  --consumer-property isolation.level=read_committed
```

| Trạng thái của `tx-probe-01` | `read_uncommitted` | `read_committed` |
| --- | --- | --- |
| Transaction mở, trước checkpoint | Thấy | Chưa thấy |
| Checkpoint hoàn tất, transaction đã commit | Thấy | Thấy |

Trigger checkpoint rồi đọc lại:

```bash
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-job.sh checkpoint "$JOB_ID"
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 8000 \
  --consumer-property isolation.level=read_committed
```

Lần này consumer `read_committed` in dòng chứa `tx-probe-01`.

### B. At-least-once để so sánh

```bash
bash ../_shared/flink-job.sh cancel "$JOB_ID"
kafka_cli topics --create --topic results-alo --partitions 3 --replication-factor 1
bash ../_shared/flink-job.sh run kafka_copy 1 \
  --delivery at-least-once --output results-alo --checkpoint-ms 120000 --start latest
```

Đợi khoảng 15 giây sau khi RUNNING rồi gửi marker mới:

```bash
echo 'alo-probe-01' | kafka_cli console-producer --topic readings
kafka_cli console-consumer --topic results-alo --from-beginning --timeout-ms 8000 \
  --consumer-property isolation.level=read_committed
```

Consumer `read_committed` thấy `alo-probe-01` **ngay, không cần checkpoint**, vì record được ghi ngoài transaction. Đổi lại, nếu job lỗi và phục hồi từ checkpoint, các record sau mốc đó được ghi lần nữa và consumer thấy bản lặp.

## Khi kết quả khác dự đoán

| Quan sát | Kiểm tra |
| --- | --- |
| `read_committed` thấy marker ngay ở lần đọc đầu | Một checkpoint vừa hoàn tất. Xem tab **Checkpoints**, rồi thử lại với marker mới như `tx-probe-02` |
| Cả hai consumer chưa thấy marker | Job đã RUNNING chưa, topic `readings` có marker chưa, tab **Exceptions** có lỗi không |
| `read_committed` vẫn chưa thấy sau lệnh checkpoint | Checkpoint đã `COMPLETED` chưa. Đợi vài giây rồi đọc lại |
| Job lỗi với `transaction.timeout.ms` | Giá trị vượt giới hạn của broker, hoặc khoảng cách checkpoint dài hơn timeout |

**Tự kiểm tra.** Producer gửi hai record cùng payload thì exactly-once cho mấy output? Hai. Exactly-once đảm bảo mỗi **offset** input tác động một lần, không loại trùng theo nội dung. Loại trùng theo nghiệp vụ cần khóa nhận diện và state riêng.

## Kết thúc lab

```bash
docker compose down
```

Topic nằm trong volume `kafka-data` và được giữ lại. Trước khi làm lại bài từ đầu, chạy `docker compose down -v` để xóa topic, offset và checkpoint của bài.
