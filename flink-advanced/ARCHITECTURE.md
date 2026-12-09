# Kiến trúc các lab Flink Java nâng cao

Các lab dùng Flink 1.20.6 ở chế độ **Standalone Session Cluster** trong Docker Compose. Một cluster có thể nhận nhiều job liên tiếp. Mỗi thư mục bài học có Compose project riêng, nên một bài có thể chạy, dừng và lưu dữ liệu độc lập với bài khác. Tài liệu này nối các điểm bạn sẽ thấy trong Java, cấu hình Compose và Flink UI khi điều tra một job. [Mục lục 15 bài](README.md) · [Cấu hình dùng chung](_shared/services.yaml) · [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/)

## 1. Cluster có những tiến trình nào?

```mermaid
flowchart TD
    H["Terminal và trình duyệt trên host"] -->|Submit và mở UI| J["JobManager"]
    J -->|Lập lịch và điều phối| T["TaskManagers"]
    T -->|Đăng ký slot và báo trạng thái| J
    T <-->|Đọc và ghi record trong bài Kafka| K["Kafka broker"]
    T -->|Ghi và đọc state| V["Volume flink-state"]
    J -->|Đọc và ghi metadata| V
    H -->|Đọc stdout qua Compose| T
```

| Thành phần | Trách nhiệm | Chỗ quan sát trong lab |
| --- | --- | --- |
| Flink CLI | Chạy Java `main` để chuẩn bị graph và submit job. Chế độ detached trả JobID | `../_shared/flink-job.sh run <Class> <p>` |
| JobManager | Nhận job, lập lịch và điều phối checkpoint. Dispatcher nhận submission, ResourceManager quản lý tài nguyên/slots, JobMaster quản lý một job cụ thể | UI **Overview**, chi tiết job, REST và log `jobmanager` |
| TaskManager | Worker JVM. Nhận task, chạy source/operator/sink và báo metrics | Log `taskmanager`, các tabs **TaskManagers**, **SubTasks**, **Metrics** |
| Kafka | Broker KRaft, chỉ có trong bài 09 và 13. Service `topics` tạo `readings` và `results` khi Kafka healthy | `docker compose ps -a`, Kafka console tools trong container `kafka` |
| `flink-state` | Named volume dùng chung giữa JobManager và TaskManagers trong cùng Compose project | `/flink-state/checkpoints` và `/flink-state/savepoints` trong containers |
| `kafka-data` | Named volume chứa log partitions và trạng thái Kafka của bài đó | Topic offsets và consumer group trong broker của bài |

Một TaskManager với nhiều slot vẫn là một JVM. Trong Compose lab, nhiều TaskManagers là nhiều container, mỗi container chạy JVM riêng. Hai cluster thuộc hai Compose projects có network và volumes riêng dù dùng cùng image. Mặc định UI từ host là `localhost:8081` và địa chỉ Kafka trong Compose network là `kafka:19092`. Khi chạy nhiều bài đồng thời, chọn `FLINK_UI_PORT` khác cho từng bài. Flink REST và Kafka bootstrap phục vụ hai mục đích khác nhau, ở hai tiến trình khác nhau.

## 2. Từ một dòng Java tới vertex trên UI

```mermaid
sequenceDiagram
    participant C as CLI
    participant J as JobManager
    participant T as TaskManager
    participant U as Flink UI
    C->>C: Chạy main và xây dataflow
    C->>J: Submit graph khi gọi execute
    J-->>C: Trả JobID cho detached submission
    T-->>J: Đăng ký slots
    J->>T: Deploy tasks khi có tài nguyên
    T-->>J: Báo trạng thái và metrics
    U->>J: Đọc job graph và trạng thái
```

1. **Graph logic.** Java tạo các transformations như source, `map`, `keyBy`, window và sink. Dùng `.name(...)` để tìm đúng bước tương ứng trong UI.
2. **Graph lập lịch.** Các operators đủ điều kiện có thể được chain vào cùng vertex. Các edge mô tả cách record đi giữa các bước, chẳng hạn forward, rebalance hoặc phân phối theo key.
3. **Graph thực thi.** Mỗi vertex có các subtask instances dựa trên parallelism. Scheduler đặt task vào slot. Chỉ số subtask trong log xác định instance của một operator. Một TaskManager có thể chạy nhiều index.
4. **Output.** `print` ghi stdout ở worker thực thi, còn KafkaSink ghi Kafka topic. Terminal submit detached chủ yếu hiển thị kết quả gửi job.

### Phân biệt các đơn vị trước khi tuning

| Câu hỏi đang xét | Cấu hình hoặc khái niệm | Ví dụ |
| --- | --- | --- |
| Một bước có bao nhiêu bản chạy? | Parallelism của operator, thường lấy từ CLI `-p` trong lab | p=2 tạo hai map instances |
| Bao nhiêu bước chạy chung một task thread? | Operator chaining | Trong bài 08, source, maps và print có thể hiện trong một vertex |
| Bao nhiêu task được đặt chung slot? | Slot sharing group | Source và map có thể dùng chung slot khi cấu hình cùng group |
| Cluster cung cấp bao nhiêu vị trí? | Slot trên mỗi TaskManager nhân số worker với cấu hình đồng nhất | Hai workers, mỗi worker hai slot, có bốn slot tổng cộng |
| Bao nhiêu phân vùng dùng để bố trí keyed state? | Max parallelism, xác định số key groups | Bài recovery dùng 128 key groups và restore từ p=1 lên p=2 |
| Kafka có bao nhiêu đơn vị đọc độc lập ở một topic? | Kafka partitions, được source enumerator giao dưới dạng splits | Ba partitions giao được cho tối đa ba readers cùng lúc khi p=4 |

Ví dụ bài 07 tắt chaining và có ba vertex, nên ở p=2 tổng cộng có sáu subtasks. Với slot sharing group mặc định, lab chỉ cần hai slot. Khi tách source thành một group riêng, nhu cầu tăng lên bốn slot cho cùng graph. Scheduler phải có đủ **slot khả dụng và phù hợp về tài nguyên**, ngoài số slot đã đăng ký. [Bài 07 · Slots và parallelism](07-slots-parallelism/README.md) · [Bài 08 · Chaining và shuffle](08-chaining-shuffle/README.md) · [Jobs and Scheduling](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/internals/job_scheduling/)

## 3. Record, event time và state đi theo đường nào?

Dùng ví dụ reading `bike-01,10` để định vị từng trách nhiệm. Khi source đọc một dòng, `map` có thể parse một dòng thành một tuple. `flatMap` dùng khi một payload chứa nhiều readings. `filter` giữ record theo điều kiện. `keyBy` chọn nơi tính toán theo device ID và ứng dụng có thể tiếp tục theo hai mục đích.

```mermaid
flowchart TD
    S["Reading tại source"] --> P["Parse và kiểm tra dữ liệu"]
    P --> K["keyBy device ID"]
    K --> A["ValueState đếm theo thiết bị"]
    K --> W["Event-time window tính trung bình"]
    E["Timestamp và watermark"] --> W
    W -->|Cửa sổ phát kết quả| R["Aggregate theo key và window"]
    W -->|Đã tới mốc dọn state| L["Side output cho event muộn"]
```

- **State theo key.** `ValueState` giữ một giá trị cho từng key. Runtime chọn đúng giá trị theo key hiện tại của record hoặc timer. Khi tăng parallelism, key groups có thể chuyển sang subtask khác. [Bài 04 · Keyed state và timers](04-keyed-state/README.md)
- **Event time và clock.** Timestamp dùng để chọn cửa sổ. Watermark cho biết tiến độ event time ở downstream. Với nhiều input, kênh hoạt động có watermark thấp nhất có thể giữ window lại. Timer theo processing time dựa vào đồng hồ runtime. [Bài 05 · Watermark](05-watermarks/README.md)
- **Lần phát đầu và cleanup.** Watermark cho phép window trigger, còn allowed lateness có thể giữ state lâu hơn để nhận event muộn và phát phiên bản cập nhật. Dữ liệu tới sau mốc cleanup có thể đi qua side output nếu cấu hình. [Bài 06 · Window](06-windows/README.md)

## 4. Khi một tiến trình dừng, Flink lấy lại mốc nào?

| Cơ chế | Khi dùng trong lab | Khôi phục gì |
| --- | --- | --- |
| Periodic hoặc manual checkpoint | Restart worker trong khi JobManager còn vận hành. Job dùng restart strategy | Source position, state và dữ liệu snapshot liên quan, theo checkpoint hoàn tất được chọn |
| Stop với savepoint | Chủ động dừng và submit lại bằng `-s` | Snapshot được chỉ định. Job mới cần graph, operator UID và state serializer tương thích |
| Kafka committed offset | Submit job mới bằng `--start committed`, không kèm snapshot | Vị trí group đã commit theo partition. Một mình offset Kafka không phục hồi keyed state |
| Kafka transactional commit | Sink exactly-once với consumer `read_committed` | Quyết định khi nào output đã ghi trở nên hiển thị đối với consumer theo chế độ đó |

Ví dụ, job đã in record số 48 rồi TaskManager dừng trước checkpoint tiếp theo. Nếu snapshot gần nhất dừng ở mốc trước 48, Flink có thể replay 48 với cùng state đã khôi phục. Với stdout, dòng 48 có thể xuất hiện lại. Với Kafka sink transactional, consumer `read_committed` theo mốc commit của transaction. Bài 11 chứng minh **state recovery**, còn bài 13 chứng minh **transaction visibility**. [Bài 11 · Checkpoint](11-checkpoints/README.md) · [Bài 12 · Savepoint](12-savepoints/README.md) · [Bài 13 · Exactly-once](13-kafka-exactly-once/README.md)

### Phạm vi của môi trường Compose

Các bài recovery chia sẻ filesystem qua cùng named volume trên một Docker host. Cluster lab dùng một JobManager và không cấu hình HA. JobManager dừng cùng cả stack sẽ làm mất phiên chạy đang điều phối. Khi thực hành dừng cả stack rồi chạy tiếp, tạo savepoint trước và restore có chỉ định đường dẫn. Cluster nhiều host cần checkpoint/savepoint storage mà các JobManager và TaskManager cùng truy cập được. [Checkpoint Storage](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints/) · [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/)

## 5. File nào có hiệu lực khi sửa cấu hình?

| Muốn biết hoặc muốn đổi | Tìm ở đâu |
| --- | --- |
| Tên Compose project, dịch vụ được chạy, volumes | `compose.yaml` trong bài. Các bài Kafka thêm `kafka`, `topics` và `kafka-data` |
| Image, slot mặc định, checkpoint storage, Java-side Prometheus reporter | `_shared/services.yaml` trong `FLINK_PROPERTIES` và service definitions |
| Cách build JAR và runtime image | `_shared/Dockerfile` và `_shared/pom.xml` |
| Java class, parallelism và tham số của job | Lệnh `flink-job.sh run <Class> <p> ...` và lớp Java tương ứng |
| Checkpoint interval, restart strategy của bài recovery, hoặc transaction timeout | `RecoveryJob.java`, `KafkaJob.java` và tham số lúc submit |

Từ thư mục lab, chạy `docker compose config` để thấy giá trị sau khi Compose resolve `extends` và biến môi trường. Ví dụ `FLINK_SLOTS=1 docker compose config` hiển thị cấu hình một slot mỗi worker. Muốn thay đổi TaskManager đang chạy, Compose cần tạo lại container với cấu hình mới. `docker compose restart` khởi động lại container với cấu hình đã có.

## 6. Chẩn đoán từ triệu chứng tới nơi cần xem

| Triệu chứng | Hai dấu hiệu để kiểm tra đầu tiên | Lab tái hiện |
| --- | --- | --- |
| CLI trả JobID nhưng job không chạy | Tổng/free slots trong Overview và lỗi scheduler trong Exceptions | [07 · Slots](07-slots-parallelism/README.md) |
| Hai phép map hiện chung một ô | Tên đầy đủ của vertex và các edge ở graph | [08 · Chaining](08-chaining-shuffle/README.md) |
| Job FINISHED nhưng terminal submit trống | `docker compose logs taskmanager` và loại sink trong code | [01 · DataStream](01-datastream-map/README.md) |
| Một subtask bận hơn hẳn | Số record theo subtask và tần suất theo key hoặc partition | [04 · Key skew](04-keyed-state/README.md) · [09 · Kafka](09-kafka-offsets/README.md) |
| Source bị backpressure | Busy/backpressure của task downstream và throughput ở từng bước | [10 · Metrics](10-metrics-backpressure/README.md) |
| Có dữ liệu nhưng window chưa phát | Timestamp đọc từ payload và `currentInputWatermark` | [05 · Watermark](05-watermarks/README.md) · [06 · Window](06-windows/README.md) |
| Worker đã lên lại nhưng số đếm nghi ngờ bị reset | Cùng JobID, `latest.restored` và đối chiếu count với input | [11 · Checkpoint](11-checkpoints/README.md) |
| Restore báo state không ánh xạ được | Operator UID nguồn/đích và state serializer | [12 · Savepoint](12-savepoints/README.md) |
| Kafka record chưa hiện với `read_committed` | Transaction đang mở hay đã commit và checkpoint mới nhất | [13 · Exactly-once](13-kafka-exactly-once/README.md) |

Khi cần kiểm tra bằng terminal, dùng `GET /overview` để xem slot, `GET /jobs/<job-id>` để lấy vertices, `GET /jobs/<job-id>/checkpoints` để xem snapshot. Metrics theo subtask có thể query qua REST như bài 10. Cổng Prometheus của mỗi worker được Docker cấp trên loopback, tra bằng `docker compose port taskmanager 9249`. Khi có hai workers, thêm `--index 2` để lấy cổng của worker thứ hai. [Flink REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/)
