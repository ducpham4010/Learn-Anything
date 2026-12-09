# Apache Flink Java nâng cao

**15 bài lab, khoảng 8–10 giờ.** Mỗi bài có `compose.yaml` và tên Compose project riêng. Các bài dùng chung image chứa code Java để chỉ cần build một lần. Các bài Kafka tự dựng broker KRaft và tạo topic riêng trong Compose project của bài đó.

**Đọc trước khi chạy lab.** [Kiến trúc Flink trong khóa học](ARCHITECTURE.md) giải thích CLI submit job ra sao, JobManager lập lịch lên TaskManager thế nào, và state nằm ở đâu khi checkpoint hoặc restore. Trong từng bài, đọc sơ đồ Mermaid, lần theo dữ liệu mẫu trong Java rồi đối chiếu với log, UI hoặc Kafka.

| Bài | Thí nghiệm |
| --- | --- |
| [01. DataStream và map](01-datastream-map/README.md) | Quan sát số record, đổi schema và thử Java type inference |
| [02. flatMap](02-flatmap/README.md) | Tách một batch thành nhiều record, bỏ batch rỗng và đo cardinality |
| [03. filter](03-filter/README.md) | Đổi điều kiện lọc, kiểm tra biên và đối chiếu hai nhánh |
| [04. keyBy, state và timer](04-keyed-state/README.md) | Theo dõi key đi vào subtask nào và chủ động gây skew |
| [05. Watermark](05-watermarks/README.md) | Replay cùng thứ tự event với hai mức out-of-orderness |
| [06. Window và late data](06-windows/README.md) | Quan sát window phát lại kết quả khi tăng allowed lateness |
| [07. Slot và parallelism](07-slots-parallelism/README.md) | Gây lỗi thiếu slot, đo thời gian chạy và tách slot sharing group |
| [08. Chaining và shuffle](08-chaining-shuffle/README.md) | So job graph và routing giữa chained, unchained và rebalance |
| [09. Kafka partitions và offsets](09-kafka-offsets/README.md) | Theo dõi partition, offset và đọc tiếp bằng committed offset |
| [10. Metrics và backpressure](10-metrics-backpressure/README.md) | Gây nghẽn downstream rồi đo trước và sau khi bỏ độ trễ |
| [11. Checkpoint](11-checkpoints/README.md) | Tạo checkpoint, restart worker và xác minh job restore |
| [12. Savepoint](12-savepoints/README.md) | Restore từ parallelism 1 lên 2 và thử UID không tương thích |
| [13. Kafka exactly-once](13-kafka-exactly-once/README.md) | So hai isolation levels trước và sau khi checkpoint commit |
| [14. reduce](14-reduce/README.md) | So rolling sum và rolling max trên từng key |
| [15. union](15-union/README.md) | Gộp nhiều nguồn cùng schema và đối chiếu số record |

## Chuẩn bị

Dùng Docker Compose v2 với khoảng 6 GB RAM cho lab một worker hoặc 8 GB khi scale hai worker. Image cố định Flink **1.20.6**, Java **17**, Kafka **4.1.2** và Kafka connector **3.4.0-1.20**. Docker build JAR bằng Maven. [Flink Downloads](https://flink.apache.org/downloads/) · [Kafka Docker](https://kafka.apache.org/41/getting-started/docker/)

Nếu muốn học slot và parallelism trước, chạy các lệnh sau từ thư mục repo. Các bài khác có command tương ứng trong README của bài.

```bash
cd flink-advanced/07-slots-parallelism
docker compose build jobmanager
FLINK_SLOTS=1 docker compose up -d --no-build
```

Mở [Flink UI](http://localhost:8081), chờ TaskManager đăng ký, rồi chạy lệnh submit trong bài. Chạy Compose từ thư mục của bài. Nếu muốn dùng UI port khác, đặt `FLINK_UI_PORT` khi gọi `docker compose up`. Khi thực hành đồng thời, dùng port khác cho từng bài.

```bash
docker compose logs --tail 100 taskmanager
bash ../_shared/flink-job.sh list
docker compose down
```

`flink-job.sh run <Class> <parallelism> [tham số job]` gọi Flink CLI với JAR của khóa học. `flink-job.sh checkpoint|list|cancel|stop ...` truyền lệnh trực tiếp cho CLI. Các lệnh là Bash, dùng được trong Bash hoặc Zsh. Lab nào có Kafka thì đợi `docker compose ps -a` báo `topics` đã `Exited (0)` trước khi submit.

Named volumes giữ dữ liệu giữa các lần chạy của cùng một bài. Với bài cần output sạch để đối chiếu, dùng topic, group hoặc transaction prefix mới theo README. `docker compose down -v` là cách reset dữ liệu, thao tác này xóa Kafka data và snapshot của Compose project đang chọn.
