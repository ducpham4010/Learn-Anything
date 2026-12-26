# Apache Flink Java nâng cao

**17 bài lab, khoảng 10–12 giờ.** Khóa học đi từ kiến trúc runtime của Flink tới DataStream API, Kafka, giám sát và chịu lỗi. Mỗi bài là một thí nghiệm nhỏ có `compose.yaml` riêng: bạn dự đoán kết quả, chạy job, rồi kiểm chứng bằng Flink UI, REST API, log hoặc Kafka.

Khóa học dành cho người đã biết Java và Docker cơ bản nhưng mới làm quen với Flink. Bạn không cần biết trước Flink: các khái niệm được định nghĩa trong [ARCHITECTURE.md](ARCHITECTURE.md) và giải thích lại tại bài dùng tới chúng. Nếu chỉ cần nhập môn nhanh với một pipeline Kafka hoàn chỉnh, xem [khóa Flink Java nhanh](../flink/README.md).

## Bắt đầu từ đâu

1. Đọc [ARCHITECTURE.md](ARCHITECTURE.md), mục 1 đến 7: các tiến trình, bảng thuật ngữ, cách code Java trở thành task, subtask, slot và thread, và hai chế độ triển khai.
2. Làm Phần I theo thứ tự. Bài 01 và 02 là nền tảng cho mọi bài sau.
3. Làm Phần II và III theo thứ tự, hoặc chọn theo nhu cầu. Mỗi bài tự khởi động cluster riêng.

## Lộ trình

### Phần I · Kiến trúc và runtime

| Bài | Câu hỏi bài trả lời | Khái niệm chính |
| --- | --- | --- |
| [01. Giải phẫu cluster](01-cluster-anatomy/README.md) | Một dòng Java trở thành operator, task, subtask, slot và thread nào? Record đi qua những JVM nào? | Client, JobManager, TaskManager, JobGraph, vertex, subtask, slot, thread |
| [02. Session và Application mode](02-session-vs-application/README.md) | `main()` chạy ở đâu? Cluster sống bao lâu? Lỗi của một job lan tới đâu? | Session cluster, application cluster, `standalone-job`, `run-application`, cô lập tài nguyên |
| [03. Slot và parallelism](03-slots-parallelism/README.md) | Vì sao job có JobID mà không chạy? Tăng parallelism có nhanh hơn không? | Slot, slot sharing group, scheduler, `NoResourceAvailableException` |
| [04. Chaining và shuffle](04-chaining-shuffle/README.md) | Vì sao hai `map` hiện chung một ô? Record có đổi subtask không? | Operator chain, forward, rebalance, edge |

### Phần II · DataStream API

| Bài | Câu hỏi bài trả lời | Khái niệm chính |
| --- | --- | --- |
| [05. DataStream và map](05-datastream-map/README.md) | Kiểu dữ liệu ở mỗi bước là gì và vì sao Flink cần biết? | `DataStream<T>`, `map`, type information |
| [06. flatMap](06-flatmap/README.md) | Một input sinh ra 0, 1 hay nhiều output? | `Collector`, cardinality |
| [07. filter](07-filter/README.md) | Record nào đi tiếp, record nào bị loại ở biên? | Predicate, hai nhánh từ một source |
| [08. union](08-union/README.md) | Gộp nhiều nguồn cùng schema thì thứ tự và số record ra sao? | `union`, vertex nhiều input |
| [09. keyBy, state và timer](09-keyed-state/README.md) | Key đi vào subtask nào? Vì sao một subtask nóng hơn? | `keyBy`, key group, `ValueState`, timer, key skew |
| [10. reduce](10-reduce/README.md) | Rolling sum và rolling max phát gì sau mỗi record? | `reduce`, rolling aggregation |
| [11. Watermark](11-watermarks/README.md) | Event time đã tiến tới đâu khi event đến sai thứ tự? | Event time, watermark, out-of-orderness |
| [12. Window và late data](12-windows/README.md) | Khi nào window phát kết quả, phát lại, hay đẩy event ra side output? | Tumbling window, allowed lateness, side output |

### Phần III · Kafka, giám sát và chịu lỗi

| Bài | Câu hỏi bài trả lời | Khái niệm chính |
| --- | --- | --- |
| [13. Kafka partitions và offsets](13-kafka-offsets/README.md) | Job mới đọc tiếp từ đâu? Bốn reader đọc ba partition thế nào? | Partition, split, committed offset |
| [14. Metrics và backpressure](14-metrics-backpressure/README.md) | Bước nào thật sự gây nghẽn? | Busy, backpressured, idle time, custom metric |
| [15. Checkpoint](15-checkpoints/README.md) | Sau khi worker chết, source và state phục hồi về mốc nào? | Checkpoint, barrier, restart strategy |
| [16. Savepoint](16-savepoints/README.md) | Đổi parallelism và nâng cấp code mà giữ được state thế nào? | Savepoint, operator UID, rescale |
| [17. Kafka exactly-once](17-kafka-exactly-once/README.md) | Vì sao một consumer thấy record trước checkpoint còn consumer kia phải chờ? | Kafka transaction, `read_committed` |

## Chuẩn bị

- Docker với Compose v2, cấp khoảng 6 GB RAM cho lab một TaskManager, 8 GB khi scale hai TaskManager.
- `curl` và `jq` trên máy host để chạy [`flink-inspect.sh`](_shared/flink-inspect.sh). macOS có sẵn cả hai từ macOS 15. Trên Linux, cài `jq` bằng trình quản lý gói.
- Bash hoặc Zsh. Mọi lệnh trong khóa học chạy được trên cả hai.

Image cố định **Flink 2.3.1**, **Java 17**, **Kafka 4.1.2** và **Kafka connector 5.1.0-2.3**. Docker build JAR bằng Maven trong lúc build image, nên máy host không cần cài Maven hay JDK. [Flink Downloads](https://flink.apache.org/downloads/) · [Kafka Docker](https://kafka.apache.org/41/getting-started/docker/)

Flink 2.4.0 ra ngày 22/12/2026, nhưng tới 26/12/2026 chưa có Kafka connector công bố hỗ trợ bản này. Khóa học vì vậy ghim 2.3.1, bản mới nhất mà Kafka connector 5.1.0 hỗ trợ chính thức.

### Khi đọc tài liệu hoặc code Flink 1.x

Nhiều bài viết và ví dụ trên mạng vẫn dùng Flink 1.x. Các khác biệt chạm tới khóa học:

| Flink 1.x | Flink 2.3 | Gặp ở |
| --- | --- | --- |
| `org.apache.flink.api.java.utils.ParameterTool` | `org.apache.flink.util.ParameterTool` | Mọi job có tham số |
| `allowedLateness(Time.milliseconds(n))` | `allowedLateness(Duration.ofMillis(n))` | [Bài 12](12-windows/README.md) |
| `RichFunction.open(Configuration)` | `open(OpenContext)` | [Bài 09](09-keyed-state/README.md) |
| `SourceFunction`, `SinkFunction` | Source và Sink V2, ví dụ `DataGeneratorSource`, `KafkaSink` | [Bài 13](13-kafka-offsets/README.md), [bài 14](14-metrics-backpressure/README.md) |
| `env.setRestartStrategy(RestartStrategies...)` | `RestartStrategyOptions` trong `Configuration` | [Bài 15](15-checkpoints/README.md) |
| Client nộp JobGraph | Client nộp StreamGraph, JobManager sinh JobGraph | [ARCHITECTURE.md mục 4](ARCHITECTURE.md#4-từ-code-java-đến-thread-bốn-lớp-đồ-thị) |
| `flink run-application -t ...` | `flink run -t kubernetes-application` hoặc `yarn-application` | [Bài 02](02-session-vs-application/README.md) |
| `flink-conf.yaml` | `config.yaml` | Cấu hình trong image. Lab đặt qua `FLINK_PROPERTIES` |

Flink không đảm bảo state tương thích giữa 1.x và 2.x. Nếu từng chạy lab với image `1.20.6`, đừng restore savepoint cũ. Chạy `docker compose down -v` trong thư mục bài để xóa volume cũ của bài đó, rồi build lại image. [Release notes Flink 2.0](https://nightlies.apache.org/flink/flink-docs-release-2.3/release-notes/flink-2.0/)

## Quy trình chung của mọi bài

Chạy lệnh từ thư mục của bài. Ví dụ với bài 01:

```bash
cd flink-advanced/01-cluster-anatomy
docker compose build jobmanager
docker compose up -d --no-build
```

Lần build đầu tạo image `learn-anything/flink-advanced:2.3.1` chứa JAR của mọi bài. Các bài sau dùng lại image này. Chỉ cần build lại khi bạn sửa code Java. Sau khi cluster lên:

1. Mở [Flink UI](http://localhost:8081) và đợi **Overview** báo đủ TaskManager và slot. Có thể kiểm tra bằng `bash ../_shared/flink-inspect.sh cluster`.
2. Với bài có Kafka (13 và 17), đợi `docker compose ps -a` báo service `topics` ở trạng thái `Exited (0)`.
3. Submit job theo README của bài.
4. Quan sát và đối chiếu với bảng kết quả dự kiến của bài.
5. Dừng lab bằng `docker compose down`.

```bash
docker compose logs --tail 100 taskmanager
bash ../_shared/flink-job.sh list
docker compose down
```

## Công cụ dùng chung

| Công cụ | Dùng để | Ví dụ |
| --- | --- | --- |
| [`_shared/flink-job.sh`](_shared/flink-job.sh) | Gọi Flink CLI trong container `jobmanager` của bài hiện tại. `run <Class> <parallelism> [tham số]` submit một class trong JAR khóa học ở chế độ detached. Các lệnh khác như `list`, `cancel`, `stop`, `checkpoint` được chuyển thẳng cho CLI. Các dòng `WARNING: Unknown module: jdk.compiler` là vô hại: image chỉ có JRE, không có module đó | `bash ../_shared/flink-job.sh run AnatomyJob 2` |
| [`_shared/flink-inspect.sh`](_shared/flink-inspect.sh) | Đọc REST API và in TaskManager, slot, vertex, edge, subtask và thread | `bash ../_shared/flink-inspect.sh job` |
| [`_shared/services.yaml`](_shared/services.yaml) | Định nghĩa dùng chung cho JobManager, TaskManager, Kafka. Các `compose.yaml` của bài kế thừa bằng `extends` | `FLINK_SLOTS=1 docker compose up -d --no-build` |

Biến môi trường mà Compose đọc:

| Biến | Mặc định | Ý nghĩa |
| --- | --- | --- |
| `FLINK_SLOTS` | `2` | Số slot mỗi TaskManager (`taskmanager.numberOfTaskSlots`) |
| `FLINK_SLOT_TIMEOUT` | `12 s` | `slot.request.timeout`: thời gian chờ slot, đồng thời là khoảng startup mà ResourceManager chờ TaskManager đăng ký trước khi báo thiếu slot |
| `FLINK_UI_PORT` | `8081` | Cổng UI trên host. Đặt cổng khác khi chạy hai bài cùng lúc. `flink-inspect.sh` đọc cùng biến này |

## Dữ liệu và reset

Mỗi bài có Compose project riêng (`flink-advanced-<số bài>-<tên>`), nên network và volume của các bài tách biệt. Named volume `flink-state` giữ checkpoint và savepoint, còn `kafka-data` giữ dữ liệu Kafka của bài 13 và 17. Cả hai được giữ qua `docker compose down`. Lệnh `docker compose down -v` xóa thêm các volume đó, tức xóa checkpoint, savepoint, topic và offset của bài đang đứng. Với bài cần output sạch để đối chiếu, dùng topic, consumer group hoặc transaction prefix mới theo README của bài thay vì reset.
