# Học từng hàm Flink DataStream qua ví dụ nhỏ

Khóa này dành cho người **mới bắt đầu với Flink**, đã biết Java cơ bản (class, method, `List`, `Map`). Mỗi bài học một hàm hoặc một nhóm hàm của Flink DataStream API như `map`, `filter`, `keyBy`, window hay join. Mỗi bài đi kèm một file Java chạy được ngay trên máy bạn, không cần cài Flink cluster, Docker hay Kafka.

Học xong, bạn sẽ:

- Đọc một job Flink lớn và biết từng dòng làm gì: record đổi kiểu ở đâu, đi sang máy nào, được nhớ lại ở đâu, và khi nào kết quả được phát ra.
- Tự viết job nhỏ dùng `map`, `flatMap`, `filter`, `keyBy`, state, timer, window và join.
- Nhận ra các lỗi hay gặp, như `InvalidTypesException`, window không ra kết quả, hay record trễ bị bỏ mà không báo gì, và biết cách sửa.

Có **21 bài**, mỗi bài 15–30 phút. Các bài dùng **Flink 1.20.6 và Java 17**, giống [khóa Flink Java nhanh](../README.md).

## Mục lục

- [Cách học một bài](#cách-học-một-bài)
- [Chuẩn bị máy](#chuẩn-bị-máy)
- [Chạy demo đầu tiên](#chạy-demo-đầu-tiên)
- [Đọc output của demo](#đọc-output-của-demo)
- [Khái niệm nền trước khi học](#khái-niệm-nền-trước-khi-học)
- [Java cần biết để đọc demo](#java-cần-biết-để-đọc-demo)
- [Hai file dùng chung: Reading và PerRecordWatermarks](#hai-file-dùng-chung-reading-và-perrecordwatermarks)
- [Lộ trình 21 bài](#lộ-trình-21-bài)
- [Bản đồ kiểu stream](#bản-đồ-kiểu-stream)
- [Áp dụng: đọc TelemetryJob từng dòng](#áp-dụng-đọc-telemetryjob-từng-dòng)
- [Xử lý sự cố](#xử-lý-sự-cố)
- [Tự kiểm tra cuối khóa](#tự-kiểm-tra-cuối-khóa)

## Cách học một bài

Mỗi bài trong thư mục [lessons/](lessons/) có cùng cấu trúc:

1. **Bài toán**: tình huống cụ thể, dữ liệu đầu vào và điều cần quan sát.
2. **Khái niệm**: hàm làm gì, nhận gì, trả gì, so sánh với hàm gần giống.
3. **Đọc code**: từng dòng quan trọng trong file demo, có link tới đúng dòng.
4. **Chạy và đọc kết quả**: lệnh chạy, output thật và giải thích từng dòng.
5. **Lỗi hay gặp**: thông báo lỗi thật mà bạn sẽ gặp và cách sửa.
6. **Thử thêm**: bài tập nhỏ. Đáp án nằm trong phần thu gọn, là kết quả đã chạy thật.

Cách học hiệu quả nhất là **đoán output trước khi chạy**. Đọc phần bài toán và code, viết ra giấy bạn nghĩ sẽ in ra gì, rồi chạy và so sánh. Chỗ nào đoán sai là chỗ bạn vừa học được điều mới.

## Chuẩn bị máy

Cần **JDK 17 trở lên** và **Maven 3.9 trở lên**. Kiểm tra:

```bash
java -version   # cần "17" hoặc lớn hơn, ví dụ openjdk version "21.0.3"
mvn -v          # cần Apache Maven 3.9.x
```

Nếu chưa có, cài theo hệ điều hành, ví dụ `brew install openjdk@17 maven` trên macOS dùng Homebrew, hoặc `sudo apt install openjdk-17-jdk maven` trên Ubuntu. Lần chạy đầu tiên Maven tải thư viện Flink từ Internet, khoảng vài trăm MB.

Máy không cài được JDK hoặc Maven có thể dùng Docker. Lệnh dưới đây chạy demo trong container có sẵn Maven và JDK 17, thư viện tải về được giữ trong named volume `operators_maven-cache`:

```bash
cd flink/operators
docker compose run --rm operators MapDemo
docker compose down -v   # khi học xong: xóa volume cache
```

## Chạy demo đầu tiên

Mọi lệnh chạy từ thư mục `flink/operators/`:

```bash
cd flink/operators
./run.sh                    # không có tham số: liệt kê các demo
./run.sh JobSkeletonDemo    # chạy một demo
```

Kết quả mong đợi, sau vài giây:

```text
Đã dựng xong graph, chưa record nào chạy.
  map đang chạy với bike-01,1000,10
out> bike-01 t=1000 speed=10
  map đang chạy với bike-02,2000,25
out> bike-02 t=2000 speed=25
Job kết thúc sau 509 ms.
```

Thấy kết quả này là máy đã sẵn sàng. Số mili giây ở dòng cuối đổi theo máy. [Bài 00](lessons/00-job-skeleton.md) giải thích từng dòng.

`./run.sh <Demo>` làm ba việc:

1. `mvn compile` biên dịch code Java vào `target/classes`.
2. `mvn dependency:build-classpath` ghi danh sách file `.jar` của Flink vào `target/classpath.txt`.
3. `java -cp ... learn.flink.operators.<Demo>` chạy hàm `main()` của demo.

Khi chạy `main()` bằng `java` như vậy, Flink tự dựng một **MiniCluster**: JobManager và TaskManager nằm chung trong JVM của bạn. Code giống hệt job chạy trên cluster thật, chỉ khác nơi chạy. Mỗi demo mất khoảng 5–10 giây, phần lớn là thời gian khởi động JVM và MiniCluster. Mọi file sinh ra nằm trong `target/`; xóa thư mục này là sạch.

**Chạy trong IDE.** Mở `flink/operators/pom.xml` như một Maven project trong IntelliJ IDEA hoặc VS Code, mở file demo và bấm Run cạnh `main()`. Khác [pom.xml của job Kafka](../pom.xml), module này để thư viện Flink ở scope `compile`, nên IDE chạy được ngay. Muốn truyền tham số như `--agg maxBy`, thêm vào mục Program arguments của cấu hình Run.

## Đọc output của demo

| Bạn thấy | Ý nghĩa |
| --- | --- |
| `kept> bike-01 t=1000 speed=10` | Dòng do `print("kept")` in ra. Phần sau `>` là `toString()` của record |
| `keyed:2> ...` | Operator chạy nhiều bản song song (nhiều **subtask**). `:2` là subtask thứ 2, đếm từ 1 |
| Dòng thụt lề `  add(...)` | Lệnh `System.out.println` đặt bên trong function, cho thấy **lúc nào** Flink gọi hàm |
| `watermark=-9223372036854775808` | Bằng `Long.MIN_VALUE`: chưa có watermark nào ([bài 10](lessons/10-watermark.md)) |
| `watermark=9223372036854775807` | Bằng `Long.MAX_VALUE`: dữ liệu đã hết, Flink đóng mọi window và chạy mọi timer còn lại |
| `(bike-01,10)` | Một `Tuple2` gồm hai giá trị `bike-01` và `10` ([bài 01](lessons/01-map.md)) |

Vài lưu ý:

- **Số subtask đếm từ 1 hay 0?** Tiền tố `print` và log Flink đếm từ 1. Hàm Java `getIndexOfThisSubtask()` đếm từ 0, nên các demo cộng thêm 1 khi in để hai cách đếm khớp nhau.
- **Thứ tự dòng có thể đổi giữa các lần chạy** khi nhiều subtask hoặc nhiều nguồn cùng in. Mỗi bài nói rõ phần nào cố định, phần nào có thể đổi.
- **Log của Flink** chỉ in mức cảnh báo để output gọn. Muốn xem MiniCluster khởi động thế nào, đổi `rootLogger.level = WARN` thành `INFO` trong [log4j2.properties](src/main/resources/log4j2.properties).

## Khái niệm nền trước khi học

Đọc lướt phần này một lần. Các bài sẽ giải thích lại kỹ khi dùng tới.

| Khái niệm | Giải thích ngắn | Học kỹ ở |
| --- | --- | --- |
| **Stream** và **record** | Stream là dòng dữ liệu chảy liên tục, không biết bao giờ hết. Mỗi phần tử là một record, ví dụ một lần xe gửi tốc độ. Trong Java, `DataStream<Reading>` là stream có mỗi record là một object `Reading` | [00](lessons/00-job-skeleton.md) |
| **Source** và **sink** | Source là nơi dữ liệu vào: Kafka, file, hoặc `fromData` trong demo. Sink là nơi dữ liệu ra: Kafka, database, hoặc `print` trong demo | [00](lessons/00-job-skeleton.md) |
| **Operator** | Một bước xử lý, ví dụ `map`, `filter`. Mỗi lời gọi trong code thường tạo một operator | [01](lessons/01-map.md)–[05](lessons/05-process-function.md) |
| **Job graph** | Sơ đồ các operator nối với nhau. Code trong `main()` chỉ **vẽ** sơ đồ; `env.execute()` mới cho dữ liệu chạy | [00](lessons/00-job-skeleton.md) |
| **Parallelism** và **subtask** | Một operator có thể chạy N bản song song, gọi là N subtask, mỗi bản xử lý một phần dữ liệu. N là parallelism | [04](lessons/04-rich-function.md), [19](lessons/19-partitioning.md) |
| **Chaining** | Các operator liền nhau, cùng parallelism, được ghép chạy trên cùng một thread để không phải gửi dữ liệu qua mạng | [01](lessons/01-map.md), [19](lessons/19-partitioning.md) |
| **Key** | Giá trị dùng để nhóm record, ví dụ `deviceId`. `keyBy` đảm bảo mọi record cùng key tới cùng một subtask | [06](lessons/06-keyby.md) |
| **State** | Dữ liệu Flink nhớ giữa các record, ví dụ "xe này đã gửi bao nhiêu lần". Flink lưu state vào checkpoint để không mất khi máy lỗi | [09](lessons/09-keyed-state.md) |
| **Event time** | Thời điểm sự kiện xảy ra, ghi trong record. Khác **processing time** là giờ trên máy khi Flink xử lý record | [10](lessons/10-watermark.md) |
| **Watermark** | Mốc event time mà Flink tin là đã nhận đủ dữ liệu tới đó. Window và timer dựa vào watermark để biết khi nào được phát kết quả | [10](lessons/10-watermark.md) |
| **Window** | Gom record theo khoảng thời gian (ví dụ mỗi 10 giây) hoặc theo số lượng để tính tổng, trung bình... | [12](lessons/12-window-assigner.md)–[14](lessons/14-late-data.md) |

## Java cần biết để đọc demo

Code Flink dùng nhiều cú pháp Java hiện đại. Nếu thấy lạ, tra bảng này:

| Cú pháp | Ví dụ trong demo | Nghĩa |
| --- | --- | --- |
| Generic `<...>` | `DataStream<Reading>` | Stream mà mỗi phần tử có kiểu `Reading`, giống `List<Reading>` là danh sách các `Reading` |
| Lambda `x -> ...` | `reading -> reading.deviceId` | Hàm ngắn không tên: nhận `reading`, trả về `reading.deviceId`. Tương đương `lambda reading: reading.device_id` trong Python |
| Lambda nhiều dòng | `line -> { ...; return Reading.parse(line); }` | Lambda có thân gồm nhiều lệnh trong `{}` và cần `return` |
| Class implement interface | `class SplitBatch implements FlatMapFunction<String, Reading>` | Cách viết function dài thành class riêng thay vì lambda. Dễ đọc, dễ test và không bị lỗi type erasure |
| Class con ẩn danh `{}` | `new OutputTag<String>("invalid") {}` | Tạo ngay một class con không tên. Flink cần cách này để đọc được kiểu `String` lúc chạy ([bài 05](lessons/05-process-function.md)) |
| `static class` lồng trong class | `public static class RouteReadings extends ...` | Class định nghĩa bên trong class demo cho gọn; `static` để nó không phụ thuộc object bên ngoài và serialize được |
| `record` | `record Order(String orderId, long timestamp, int amount)` | Class chỉ chứa dữ liệu, Java tự sinh constructor, getter `orderId()`, `equals`, `toString` |
| `var` | `var env = StreamExecutionEnvironment.getExecutionEnvironment();` | Để compiler tự suy ra kiểu biến |
| `switch` với `->` | `case "sum" -> byDevice.sum("speed");` | Switch trả về giá trị, không cần `break` |
| `transient` | `private transient Map<String, String> owners;` | Field không được serialize khi Flink gửi function sang TaskManager ([bài 04](lessons/04-rich-function.md)) |
| `@Override` | trên `map`, `open`, `processElement` | Nhờ compiler kiểm tra method này thật sự ghi đè method của lớp cha |

## Hai file dùng chung: Reading và PerRecordWatermarks

**[Reading.java](src/main/java/learn/flink/operators/Reading.java)** là class tự viết cho khóa học, không phải kiểu có sẵn của Flink. Nó mô tả một lần xe gửi tốc độ:

```java
public class Reading {
    public String deviceId;   // xe nào, ví dụ "bike-01"
    public long timestamp;    // thời điểm đo, tính bằng mili giây
    public int speed;         // tốc độ
}
```

- `Reading.parse("bike-01,1000,10")` đọc dòng CSV thành object. Dòng sai định dạng ném `IllegalArgumentException`.
- `Reading.of("bike-01", 1000, 10)` tạo nhanh một object.
- `toString()` quyết định cách `print` hiển thị: `bike-01 t=1000 speed=10`.

Class viết theo kiểu **POJO**: class `public`, có constructor rỗng `Reading()`, field `public`. Khi đủ ba điều kiện này, Flink tự tạo serializer nhanh cho class và cho phép chọn field theo tên, như `sum("speed")` ở [bài 08](lessons/08-rolling-aggregation.md). Thiếu một điều kiện, Flink lùi về serializer tổng quát Kryo, chậm hơn và không chọn field theo tên được. Timestamp trong khóa học dùng số nhỏ cho dễ đọc: `1000` là giây thứ 1, `12000` là giây thứ 12.

**[PerRecordWatermarks.java](src/main/java/learn/flink/operators/PerRecordWatermarks.java)** là công cụ cho các bài về thời gian (10–14 và 18). Nó phát watermark ngay sau mỗi record để output giống nhau ở mọi lần chạy. [Bài 10](lessons/10-watermark.md) giải thích vì sao cần nó và nó khác cách chuẩn của Flink ở đâu.

## Lộ trình 21 bài

Học theo thứ tự. Mỗi phần dựa trên phần trước.

| Bài | Hàm chính | Câu hỏi bài trả lời | Demo |
| --- | --- | --- | --- |
| **Phần A. Khung job và xử lý từng record** | | | |
| [00. Khung một job](lessons/00-job-skeleton.md) | `getExecutionEnvironment`, `fromData`, `print`, `execute` | Code trong `main()` chạy lúc nào, record chạy lúc nào? | [JobSkeletonDemo](src/main/java/learn/flink/operators/JobSkeletonDemo.java) |
| [01. map](lessons/01-map.md) | `map`, `returns` | Biến mỗi record thành đúng một record khác thế nào? Khi nào Flink cần `returns(...)`? | [MapDemo](src/main/java/learn/flink/operators/MapDemo.java) |
| [02. flatMap](lessons/02-flatmap.md) | `flatMap`, `Collector` | Một record sinh ra 0, 1 hay nhiều record? | [FlatMapDemo](src/main/java/learn/flink/operators/FlatMapDemo.java) |
| [03. filter](lessons/03-filter.md) | `filter` | Giữ hay bỏ record theo điều kiện thế nào? | [FilterDemo](src/main/java/learn/flink/operators/FilterDemo.java) |
| [04. Rich function](lessons/04-rich-function.md) | `RichMapFunction`, `open`, `close`, `getRuntimeContext` | Mở kết nối, nạp dữ liệu tra cứu một lần ở đâu? | [RichFunctionDemo](src/main/java/learn/flink/operators/RichFunctionDemo.java) |
| [05. ProcessFunction và side output](lessons/05-process-function.md) | `process`, `OutputTag`, `getSideOutput` | Tách một stream thành nhiều nhánh khác kiểu thế nào? | [ProcessFunctionDemo](src/main/java/learn/flink/operators/ProcessFunctionDemo.java) |
| **Phần B. Key và state** | | | |
| [06. keyBy](lessons/06-keyby.md) | `keyBy`, key group | Record của mỗi key đi tới subtask nào? | [KeyByDemo](src/main/java/learn/flink/operators/KeyByDemo.java) |
| [07. reduce](lessons/07-reduce.md) | `reduce` | Cộng dồn theo key và phát kết quả sau mỗi record thế nào? | [ReduceDemo](src/main/java/learn/flink/operators/ReduceDemo.java) |
| [08. sum, min, max, minBy, maxBy](lessons/08-rolling-aggregation.md) | `sum`, `min`, `minBy`, `max`, `maxBy` | `max` khác `maxBy` ở đâu? | [RollingAggregationDemo](src/main/java/learn/flink/operators/RollingAggregationDemo.java) |
| [09. Keyed state](lessons/09-keyed-state.md) | `ValueState`, `ListState`, `MapState` | Mỗi key nhớ gì giữa các record? | [KeyedStateDemo](src/main/java/learn/flink/operators/KeyedStateDemo.java) |
| **Phần C. Thời gian và window** | | | |
| [10. Watermark](lessons/10-watermark.md) | `assignTimestampsAndWatermarks`, `WatermarkStrategy` | Event time đã tiến tới đâu? Record nào bị coi là trễ? | [WatermarkDemo](src/main/java/learn/flink/operators/WatermarkDemo.java) |
| [11. Timer](lessons/11-timer.md) | `registerEventTimeTimer`, `onTimer` | Phát hiện "không có dữ liệu trong 5 giây" thế nào? | [TimerDemo](src/main/java/learn/flink/operators/TimerDemo.java) |
| [12. Window assigner](lessons/12-window-assigner.md) | tumbling, sliding, session, `countWindow`, `windowAll` | Record rơi vào window nào? | [WindowAssignerDemo](src/main/java/learn/flink/operators/WindowAssignerDemo.java) |
| [13. Window function](lessons/13-window-function.md) | `reduce`, `aggregate`, `process` trên window | Window tính dần hay giữ hết record rồi mới tính? | [WindowFunctionDemo](src/main/java/learn/flink/operators/WindowFunctionDemo.java) |
| [14. Late data](lessons/14-late-data.md) | `allowedLateness`, `sideOutputLateData` | Record tới sau khi window đã đóng đi đâu? | [LateDataDemo](src/main/java/learn/flink/operators/LateDataDemo.java) |
| **Phần D. Nhiều stream** | | | |
| [15. union](lessons/15-union.md) | `union` | Gộp các stream cùng kiểu thì thứ tự ra sao? | [UnionDemo](src/main/java/learn/flink/operators/UnionDemo.java) |
| [16. connect](lessons/16-connect.md) | `connect`, `KeyedCoProcessFunction` | Hai stream khác kiểu dùng chung state thế nào? | [ConnectDemo](src/main/java/learn/flink/operators/ConnectDemo.java) |
| [17. Broadcast state](lessons/17-broadcast-state.md) | `broadcast`, `BroadcastProcessFunction` | Gửi rule mới tới mọi subtask khi job đang chạy thế nào? | [BroadcastStateDemo](src/main/java/learn/flink/operators/BroadcastStateDemo.java) |
| [18. Join: window, interval, coGroup](lessons/18-joins.md) | `join`, `intervalJoin`, `coGroup` | Ghép order với payment theo thời gian thế nào? | [WindowJoinDemo](src/main/java/learn/flink/operators/WindowJoinDemo.java), [IntervalJoinDemo](src/main/java/learn/flink/operators/IntervalJoinDemo.java), [CoGroupDemo](src/main/java/learn/flink/operators/CoGroupDemo.java) |
| **Phần E. Phân phối record và gọi dịch vụ ngoài** | | | |
| [19. Partitioning](lessons/19-partitioning.md) | `rebalance`, `rescale`, `shuffle`, `broadcast`, `global`, `forward`, `partitionCustom` | Record đi sang subtask nào ở bước kế tiếp? | [PartitioningDemo](src/main/java/learn/flink/operators/PartitioningDemo.java) |
| [20. Async I/O](lessons/20-async-io.md) | `AsyncDataStream`, `RichAsyncFunction` | Gọi database hoặc HTTP mà không làm chậm cả job thế nào? | [AsyncIoDemo](src/main/java/learn/flink/operators/AsyncIoDemo.java) |

## Bản đồ kiểu stream

Khi đọc code Flink, hãy để ý **kiểu trả về** của mỗi lời gọi. Kiểu quyết định hàm nào gọi tiếp được: chỉ `KeyedStream` mới có `reduce`, `sum` và state theo key; chỉ `WindowedStream` mới có `aggregate` theo window. Mỗi lần kiểu đổi là một bước có ý nghĩa trong job.

Một stream:

```mermaid
flowchart LR
    ENV["StreamExecutionEnvironment"] -->|"fromSource, fromData"| DS["DataStream"]
    DS -->|"map, flatMap, filter, process"| OUT["DataStream mới"]
    DS -->|"keyBy"| KS["KeyedStream"]
    KS -->|"reduce, sum, max, process"| OUT
    KS -->|"window, countWindow"| WS["WindowedStream"]
    WS -->|"reduce, aggregate, process"| OUT
    DS -->|"windowAll"| AWS["AllWindowedStream"]
    AWS -->|"reduce, aggregate, process"| OUT
    OUT -->|"print, sinkTo"| SINK["DataStreamSink"]
```

Hai stream:

```mermaid
flowchart LR
    A["DataStream A"] -->|"union với stream cùng kiểu"| OUT["DataStream mới"]
    A -->|"connect DataStream B"| CS["ConnectedStreams"]
    CS -->|"keyBy rồi process, map, flatMap"| OUT
    A -->|"join, coGroup rồi where, equalTo, window"| JS["JoinedStreams, CoGroupedStreams"]
    JS -->|"apply"| OUT
    A -->|"keyBy rồi intervalJoin, between"| IJ["IntervalJoined"]
    IJ -->|"process"| OUT
    B["DataStream B"] -->|"broadcast với descriptor"| BS["BroadcastStream"]
    A -->|"connect BroadcastStream"| BCS["BroadcastConnectedStream"]
    BS -.-> BCS
    BCS -->|"process"| OUT
```

## Áp dụng: đọc TelemetryJob từng dòng

Sau khi học xong các bài, mở [TelemetryJob.java](../src/main/java/learn/flink/TelemetryJob.java), job Kafka của khóa nhanh, và đọc `main()` theo bảng dưới. Mỗi dòng code ứng với một bài bạn đã học.

| Dòng | Code | Ý nghĩa | Bài |
| --- | --- | --- | --- |
| [43](../src/main/java/learn/flink/TelemetryJob.java#L43) | `getExecutionEnvironment()` | Tạo environment. Submit bằng `flink run` thì đây là cluster thật | [00](lessons/00-job-skeleton.md) |
| [56](../src/main/java/learn/flink/TelemetryJob.java#L56) | `env.fromSource(source, ..., "Kafka input")` | Source đọc Kafka, thay cho `fromData` trong demo. Stream không có điểm kết thúc | [00](lessons/00-job-skeleton.md) |
| [60](../src/main/java/learn/flink/TelemetryJob.java#L60) | `.map(String::trim)` | Mỗi message thành đúng một chuỗi đã bỏ khoảng trắng | [01](lessons/01-map.md) |
| [61](../src/main/java/learn/flink/TelemetryJob.java#L61) | `.flatMap(new ParseBatch())` | Một message chứa nhiều reading, tách thành nhiều record, bỏ dòng hỏng | [02](lessons/02-flatmap.md) |
| [62](../src/main/java/learn/flink/TelemetryJob.java#L62) | `.filter(reading -> reading.speed >= 0 && ...)` | Bỏ tốc độ vô lý | [03](lessons/03-filter.md) |
| [64](../src/main/java/learn/flink/TelemetryJob.java#L64) | `.assignTimestampsAndWatermarks(forBoundedOutOfOrderness(2s)...)` | Lấy event time từ `timestampMillis`, cho phép tới trễ 2 giây | [10](lessons/10-watermark.md) |
| [70](../src/main/java/learn/flink/TelemetryJob.java#L70) | `readings.keyBy(reading -> reading.deviceId)` | Gom theo xe. Biến `byDevice` được dùng cho hai nhánh | [06](lessons/06-keyby.md) |
| [73](../src/main/java/learn/flink/TelemetryJob.java#L73) | `.process(new CountByDevice())` | Đếm số reading mỗi xe bằng `ValueState` | [09](lessons/09-keyed-state.md) |
| [76](../src/main/java/learn/flink/TelemetryJob.java#L76) | `.window(TumblingEventTimeWindows.of(10s))` | Window 10 giây theo event time | [12](lessons/12-window-assigner.md) |
| 77–78 | `.sideOutputLateData(...)`, `.aggregate(new SpeedTotals(), new FormatWindow())` | Đẩy record trễ ra side output; tính trung bình tốc độ bằng aggregate + process | [13](lessons/13-window-function.md), [14](lessons/14-late-data.md) |
| [96](../src/main/java/learn/flink/TelemetryJob.java#L96) | `runningCounts.union(windowResults, lateReadings)` | Gộp ba nhánh cùng kiểu `String` về một sink | [15](lessons/15-union.md) |
| [97](../src/main/java/learn/flink/TelemetryJob.java#L97) | `.sinkTo(sink)` | Ghi ra Kafka, thay cho `print` | [00](lessons/00-job-skeleton.md) |
| [99](../src/main/java/learn/flink/TelemetryJob.java#L99) | `env.execute(...)` | Gửi graph cho Flink chạy | [00](lessons/00-job-skeleton.md) |

Các lời gọi `.name(...)` và `.uid(...)` không đổi kết quả tính toán. `name` đặt tên hiển thị trong Flink UI và log. `uid` gắn state của operator với một tên cố định, để khi nâng cấp code và khôi phục từ savepoint, Flink tìm lại đúng state.

Quy trình chung để đọc một job lớn bất kỳ:

1. **Tìm hai đầu**: `fromSource` (hoặc `fromData`) và `sinkTo` (hoặc `print`), rồi `execute`.
2. **Lần theo kiểu stream** bằng [bản đồ ở trên](#bản-đồ-kiểu-stream). Mỗi lần kiểu đổi là một bước có ý nghĩa.
3. **Đánh dấu nơi record đổi subtask**: `keyBy`, `rebalance`, `broadcast` và mọi chỗ parallelism thay đổi ([bài 19](lessons/19-partitioning.md)). Nếu job chậm, đây là nơi thường thấy nghẽn.
4. **Mở từng function class**: đọc `open()` để biết tạo state và kết nối gì, `processElement` hoặc `map` cho logic từng record, `onTimer` cho logic theo thời gian.
5. **Liệt kê state**: tên trong descriptor, kiểu dữ liệu, và `uid` của operator chứa nó.
6. **Tìm thời gian**: `assignTimestampsAndWatermarks`, `window`, timer. Kết quả không ra thì kiểm tra watermark trước tiên.

## Xử lý sự cố

| Triệu chứng | Nguyên nhân và cách sửa |
| --- | --- |
| `./run.sh: Permission denied` | File mất quyền chạy. Chạy `chmod +x run.sh` hoặc dùng `bash run.sh MapDemo` |
| `mvn: command not found` | Chưa cài Maven, hoặc Maven chưa có trong `PATH`. Xem [Chuẩn bị máy](#chuẩn-bị-máy) |
| `UnsupportedClassVersionError` hoặc `release version 17 not supported` | JDK cũ hơn 17. Kiểm tra `java -version` và biến `JAVA_HOME` |
| `ClassNotFoundException: learn.flink.operators.Xyz` | Sai tên demo. Chạy `./run.sh` không tham số để xem danh sách. Tên phân biệt chữ hoa chữ thường |
| Lần đầu chạy rất lâu | Maven đang tải thư viện. Các lần sau nhanh hơn nhiều |
| VS Code báo `... is not on the classpath` | VS Code chưa nhận module mới. Chạy lệnh "Java: Clean Java Language Server Workspace" hoặc mở thẳng thư mục `flink/operators` |
| Thứ tự dòng khác với bài | Bình thường với các demo có nhiều subtask hoặc nhiều source. Bài học nói rõ phần nào cố định |
| Không thấy output của `print` khi chạy trên cluster thật | Trên cluster, `print` và `System.out` ghi vào file log `.out` của TaskManager, không ra terminal nơi bạn chạy `flink run` |

## Tự kiểm tra cuối khóa

1. `readings.map(r -> Tuple2.of(r.deviceId, r.speed)).keyBy(t -> t.f0)` báo `InvalidTypesException`. Sửa thế nào?
2. Code dùng `keyBy(deviceId).max("speed")` để tìm "reading nhanh nhất của mỗi xe" rồi in timestamp của nó. Sai ở đâu?
3. Job có window 1 phút theo event time, chạy 10 phút vẫn không có output. Ba điều đầu tiên cần kiểm tra là gì?
4. Rule cấu hình áp dụng cho mọi thiết bị và thay đổi khi job đang chạy. Dùng `connect` + `keyBy` hay broadcast state?
5. Order và payment có thể lệch nhau qua mốc phút. Nên dùng window join hay interval join?
6. `HashMap` để làm field trong `RichMapFunction` để đếm số record mỗi xe. Có vấn đề gì?

<details>
<summary>Đáp án</summary>

1. Thêm `.returns(Types.TUPLE(Types.STRING, Types.INT))` sau `map`, hoặc viết function thành class có kiểu generic rõ ràng ([bài 01](lessons/01-map.md)).
2. `max` chỉ cập nhật field `speed`; timestamp vẫn là của record đầu tiên của key. Dùng `maxBy("speed")` ([bài 08](lessons/08-rolling-aggregation.md)).
3. Đã gọi `assignTimestampsAndWatermarks` chưa; timestamp lấy từ field nào và tính bằng mili giây hay giây; có partition hay subtask nguồn nào không có dữ liệu giữ watermark đứng yên không, khi đó cần `withIdleness` ([bài 10](lessons/10-watermark.md), [12](lessons/12-window-assigner.md)).
4. Broadcast state: rule không thuộc về key nào và mọi subtask đều cần ([bài 17](lessons/17-broadcast-state.md)).
5. Interval join: khoảng chờ tính riêng cho từng order, không bị cắt bởi biên window cố định ([bài 18](lessons/18-joins.md)).
6. `HashMap` không nằm trong checkpoint nên mất khi job restart, và không được chia lại khi đổi parallelism. Dùng `keyBy` + `ValueState` ([bài 09](lessons/09-keyed-state.md)).

</details>

## Tài liệu chính thức

- [DataStream API overview](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/)
- [Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/)
- [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/)
- [Timely Stream Processing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/time/)
