# Các khái niệm cốt lõi của Flink

## DataStream và Java

`DataStream<T>` biểu diễn luồng bản ghi kiểu `T`. Các lời gọi biến đổi xây dựng job graph. Khi gọi `env.execute(...)`, Flink submit graph để scheduler chạy các subtask. Nếu quen Python, kiểu `DataStream<TelemetryEvent>` có thể đọc như một luồng `TelemetryEvent` mà trình biên dịch Java kiểm tra kiểu; `reading -> reading.deviceId` tương đương ý tưởng `lambda reading: reading.device_id`.

```mermaid
flowchart TD
    S["Kafka input"] --> P["Trim, parse, filter"]
    P --> K["Event time và keyBy"]
    K --> C["Đếm theo thiết bị"]
    K --> W["Window 10 giây"]
    W --> L["Side output cho event muộn"]
    C --> O["Kafka output"]
    W --> O
    L --> O
```

| Operator | Đầu ra trên mỗi đầu vào | Ví dụ trong lab |
| --- | --- | --- |
| `map` | Đúng một record | `String::trim` bỏ khoảng trắng ngoài batch |
| `flatMap` | Từ 0 đến nhiều record | Tách chuỗi theo `\|`, parse từng phần rồi gọi `out.collect(event)` |
| `filter` | 0 hoặc 1 record gốc | Giữ tốc độ trong khoảng 0–200 |
| `keyBy` | Phân phối record theo khóa | Mọi reading của một `deviceId` được đưa tới cùng một subtask của operator kế tiếp tại thời điểm đó |
| `process` | Do hàm quyết định | Cập nhật `ValueState<Long>`, phát số đếm. `KeyedProcessFunction` còn hỗ trợ timer |
| `window` + `aggregate` | Một aggregate khi cửa sổ lab kích hoạt | Cộng số readings và tổng tốc độ theo thiết bị trong từng 10 giây |
| `union` | Gộp các stream cùng kiểu | Đưa ba nhánh `count`, `window` và `late` về cùng Kafka sink |

`reduce` có dạng `(T, T) -> T`. Ví dụ, `keyBy(...).reduce(...)` tạo kết quả tích lũy theo khóa và trả ra cùng kiểu dữ liệu. Trong bài tốc độ trung bình, `AggregateFunction<IN, ACC, OUT>` cho phép lưu cặp **count, sum** để tính trung bình ở cuối cửa sổ. `ProcessWindowFunction` sau đó gắn `deviceId`, thời điểm bắt đầu và kết thúc của window. [DataStream Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/) · [Windows](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/)

Ở class `CountByDevice`, `open(OpenContext)` tạo handle tới state và đăng ký metric một lần cho mỗi lần khởi tạo operator instance. `processElement(...)` chạy với từng reading. `@Override` yêu cầu compiler kiểm tra signature. `transient` để Flink khởi tạo lại handle tại TaskManager. Giá trị `eventCount.value()` do Flink quản lý và được lưu theo từng khóa trong checkpoint. [Working with State](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/)

## Event time, watermark và late data

- **Event time** lấy từ `timestampMillis` trong payload. **Processing time** là thời gian ở máy chạy subtask. Dữ liệu mẫu mang timestamp cố định để có thể replay.
- **Watermark** biểu thị tiến độ event time. Generator của lab phát watermark gần bằng timestamp lớn nhất đã thấy trừ 2 giây. Operator nhận nhiều luồng dựa vào watermark nhỏ nhất trong các đầu vào đang hoạt động. `withIdleness(3s)` cho phép bỏ qua đầu vào im lặng cho tới lúc nó có dữ liệu trở lại.
- **Tumbling window** chia event time thành các khoảng 10 giây liền nhau, chẳng hạn `[1760000000000, 1760000010000)`. Bản ghi có timestamp `1760000015000` giúp đẩy watermark qua cuối window đầu tiên khi các subtask còn lại idle. Window kế tiếp có thể chờ thêm record để đóng. Timer theo event time dựa vào tiến độ watermark.
- **Late data** trong bài là reading đến sau khi watermark đã qua ngưỡng dọn window. Lab giữ allowed lateness mặc định bằng 0 và dùng `sideOutputLateData` để vẫn quan sát được reading này.

[Watermark và idle input](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/) · [Allowed lateness](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/#allowed-lateness)

## Kafka connector, offsets và đảm bảo đầu ra

| Thành phần | Thiết lập trong lab |
| --- | --- |
| Broker | `kafka:19092` từ các container. `localhost:9092` từ máy host |
| `KafkaSource` | `SimpleStringSchema` đọc value thành UTF-8. `OffsetsInitializer.earliest()` đọc từ đầu khi submit phiên mới không restore |
| Offset khi recovery | Source khôi phục partition offsets trong snapshot. Group ID và offsets Kafka hữu ích để theo dõi tiến độ |
| `KafkaSink` | UTF-8 key là `deviceId`. Value là chuỗi CSV. Lab bật checkpoint và dùng `AT_LEAST_ONCE` |
| Exactly-once với Kafka | Đổi sink sang `EXACTLY_ONCE`, cấu hình `transactionalIdPrefix` riêng cho job, đặt transaction timeout phù hợp với checkpoint và thời gian phục hồi, đọc với consumer `isolation.level=read_committed` |

Quyết định partition cho Kafka đầu vào đến từ Kafka producer. `keyBy` trong Flink chọn subtask tính toán và là một lần phân phối lại theo khóa khi cần. Tăng partitions có thể tăng mức song song đọc. Một khóa có lưu lượng cao vẫn dồn tải lên một subtask của operator keyed. [Flink Kafka connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)

## Operator, subtask, task và slot

| Khái niệm | Cách nhìn trong lab |
| --- | --- |
| JobManager | Điều phối job, lập lịch và điều phối checkpoint |
| TaskManager | Worker JVM chạy task. Compose khai báo một worker có 2 slots |
| Operator | Một bước logic, ví dụ `Filter speed` |
| Subtask | Một instance xử lý của operator. `-p 2` thường tạo hai instance cho mỗi operator trong graph này |
| Task và chaining | Flink có thể ghép nhiều operator subtask liên tiếp thành một task chạy trên cùng một thread. Tìm vertex có nhiều tên nối nhau trong UI |
| Slot và slot sharing | Một phần tài nguyên của TaskManager. Với slot sharing mặc định, các subtask thuộc các vertex khác nhau của cùng job có thể chia sẻ slot |
| Parallelism | Số subtask của một operator. Lab lấy mặc định từ CLI `-p`. Có thể đặt riêng qua `.setParallelism(n)` |
| Max parallelism | Số key group và mức trần để scale operator keyed. Lab cố định 128 để đổi parallelism khi restore |

Với cùng nhóm slot sharing, hai vertex có parallelism 2 thường cần **2 slot**, mỗi slot có thể chứa một subtask từ mỗi vertex. Nếu đổi job thành parallelism 4, cấp 4 slot cho bài này. Khi topic chỉ có 3 partition, tối đa 3 source reader có partition để xử lý dù graph có 4 source subtasks. [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/) · [Jobs and Scheduling](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/internals/job_scheduling/)

## Metrics để đọc khi job chậm

| Dấu hiệu | Xem ở đâu và đọc thế nào |
| --- | --- |
| Kafka lag tăng | Xem `pendingRecords` của source nếu được expose hoặc mô tả consumer group bằng `kafka-consumer-groups.sh`. Group lag dựa trên offset đã commit nên có thể đi sau tiến độ xử lý |
| Throughput giảm | So `numRecordsInPerSecond` và `numRecordsOutPerSecond` ở các task hoặc operator liên quan. Chênh lệch là bình thường ở filter và aggregate |
| Backpressure cao | Xem tab **Back Pressure** hoặc `backPressuredTimeMsPerSecond`. Đi theo graph về phía sink để tìm subtask downstream có `busyTimeMsPerSecond` cao, rồi đối chiếu với throughput, phân bố key và độ trễ ghi Kafka |
| Task ít dữ liệu | `idleTimeMsPerSecond` cao. So số đọc từng subtask và phân bố Kafka partition trước khi tăng parallelism |
| Window không ra | Kiểm tra `currentInputWatermark` của window operator và timestamp của các reading mới. So các luồng đầu vào xem luồng nào đang giữ watermark |
| Dữ liệu lỗi | `malformed_readings` tăng ở parser và `processed_readings` tăng sau filter. Hai counter này theo vòng đời subtask và có thể reset sau restart |

**Counter** đếm số lần, **Gauge** đọc giá trị hiện tại, **Meter** theo dõi tốc độ và **Histogram** mô tả phân phối. Lab đăng ký metric Java qua `getRuntimeContext().getMetricGroup()`. Kiểm tra từng subtask trước khi cộng số liệu. [Flink Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/) · [Kafka Monitoring](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/#monitoring)

## Checkpoint và savepoint

| | Checkpoint | Savepoint |
| --- | --- | --- |
| Dùng khi | Flink phục hồi tự động sau lỗi trong lúc job đang vận hành | Chủ động dừng, đổi parallelism, nâng cấp hoặc chuyển job |
| Trigger trong lab | Flink kích hoạt mỗi 5 giây | Người vận hành chạy `flink stop --savepointPath ...` |
| Bên trong | Snapshot nhất quán của state và source position | Snapshot nhất quán của state và source position, được tham chiếu bằng path |
| Sau đó | Scheduler phục hồi checkpoint hoàn tất gần nhất khi restart job | Submit bằng `flink run -s <path> ...` để khôi phục snapshot đã chọn |
| Vòng đời | Flink quản lý retention. Muốn giữ sau cancel cần cấu hình externalized checkpoint phù hợp | Người vận hành quản lý path và dọn khi hết nhu cầu |

`env.enableCheckpointing(5_000)` dùng checkpoint mode mặc định `EXACTLY_ONCE` cho state do Flink quản lý. Kafka sink vẫn có delivery guarantee riêng theo cấu hình trong code.

Checkpoint barriers đi qua job graph. Với **aligned checkpoint**, operator nhiều đầu vào phối hợp các barrier để snapshot tại cùng một ranh giới logic. **Unaligned checkpoint** có thể giảm thời gian chờ barrier khi có backpressure bằng cách lưu thêm dữ liệu đang nằm trong buffer. Trong bài này, **state backend** mặc định là HashMap và **checkpoint storage** là filesystem. Named volume chung cho hai loại Flink process đủ dùng trên máy lab. Với cluster nhiều máy, dùng storage mà tất cả worker và JobManager cùng truy cập được. [Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) · [Checkpoint Storage](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints/) · [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/)

`flink savepoint <job-id> <path>` tạo snapshot trong khi job tiếp tục chạy. `flink stop --savepointPath <path> <job-id>` tạo snapshot và kết thúc job. `--drain` gửi watermark tối đa để kích hoạt các event-time timers còn lại trước khi dừng. Khi định resume streaming như bài lab, dùng `stop` mà không bật `--drain`. Khi nâng cấp code, giữ `uid(...)`, kiểm tra tính tương thích serializer của state và giữ max parallelism phù hợp. [Flink CLI](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/cli/) · [Application State Compatibility](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/upgrading/#application-state-compatibility)

## Tự kiểm tra

1. Nếu một Kafka value chứa hai readings hợp lệ, một segment lỗi và một reading tốc độ âm, parser phát bao nhiêu records? Filter phát bao nhiêu?
2. Job parallelism 4, đủ 4 slots, nguồn có 3 partitions. Có bao nhiêu source reader tối đa có partition để đọc? Với fixture hiện tại có bao nhiêu partition nhận dữ liệu?
3. Sau failure, tại sao `ValueState` phục hồi đúng mà Kafka vẫn có thể nhận record lặp?
4. Nếu submit mới với cùng group ID nhưng bỏ `-s`, số đếm sẽ bắt đầu từ đâu khi replay?

<details>
<summary>Đáp án</summary>

1. Parser phát 3 và tăng counter lỗi 1. Filter chỉ phát 2.
2. Tối đa 3 source readers có partition. Fixture chỉ ghi vào 1 partition vì tất cả Kafka records dùng key `lab`.
3. Checkpoint đưa source offsets và state về cùng một mốc. Một record đã được sink ghi sau mốc đó có thể được xử lý lại. Sink lab cam kết `AT_LEAST_ONCE`.
4. Job bắt đầu với state rỗng, source đọc từ offsets sớm nhất còn giữ theo cấu hình lab. Reading hợp lệ đầu tiên của mỗi thiết bị phát `count,1`.

</details>
