# Từng hàm DataStream qua ví dụ nhỏ

Mỗi file Java trong [src/main/java/learn/flink/operators/](src/main/java/learn/flink/operators/) minh họa một hàm hoặc một nhóm hàm của Flink DataStream API: `map`, `keyBy`, `filter`, window, join, state, timer... Mỗi demo dùng vài record cố định, chạy trên MiniCluster ngay trong JVM của bạn trong khoảng 10 giây và in ra từng bước để đối chiếu. Không cần Docker cluster hay Kafka.

Mục tiêu là khi mở một job lớn, bạn đọc được từng lời gọi: record đổi kiểu ở đâu, đổi subtask ở đâu, state nằm ở đâu và khi nào output được phát. Phiên bản giống khóa học: **Flink 1.20.6, Java 17**.

## Chạy demo

Cần JDK 17 trở lên và Maven 3.9. Đứng ở thư mục `flink/operators/`:

```bash
cd flink/operators
./run.sh                                   # liệt kê các demo
./run.sh MapDemo
./run.sh WindowAssignerDemo --type session
```

[run.sh](run.sh) chạy `mvn compile`, ghi classpath vào `target/classpath.txt`, rồi gọi `java -cp ... learn.flink.operators.<Demo>`. Lần đầu Maven tải dependency nên lâu hơn. Các file sinh ra chỉ nằm trong `target/`, xóa thư mục này là sạch.

Trong IntelliJ hoặc VS Code, mở `flink/operators/pom.xml` như một Maven project rồi bấm Run trên `main()` của demo. Khác với [pom.xml của job Kafka](../pom.xml), module này để Flink ở scope `compile` vì không đóng gói lên cluster, nên IDE chạy được ngay mà không cần bật tùy chọn "provided scope".

Máy chưa có JDK hoặc Maven có thể chạy trong container Maven + JDK 17. Maven cache nằm trong named volume `operators_maven-cache`, xóa bằng `docker compose down -v`.

```bash
docker compose run --rm operators MapDemo
```

### Đọc output

| Bạn thấy | Ý nghĩa |
| --- | --- |
| `kept> ...` | Dòng do `print("kept")` in ra, operator chạy parallelism 1 |
| `keyed:2> ...` | Operator chạy nhiều subtask; dòng này từ subtask thứ 2, đếm từ 1. API `getIndexOfThisSubtask()` đếm từ 0, nên các demo cộng 1 để khớp với tiền tố này và với tên task trong log Flink |
| Dòng thụt lề `  add(...)` | `System.out.println` bên trong function, cho thấy lúc Flink gọi hàm |
| `watermark=-9223372036854775808` | `Long.MIN_VALUE`: chưa có watermark nào |
| `watermark=9223372036854775807` | `Long.MAX_VALUE`: source có giới hạn đã hết dữ liệu, Flink đẩy watermark lên cực đại để đóng mọi window và chạy mọi timer |

Mỗi demo đặt parallelism bằng `env.setParallelism(...)`. Nếu không đặt, MiniCluster dùng số CPU của máy và output sẽ khác giữa các máy. Khi nhiều subtask hoặc nhiều source cùng in, thứ tự dòng có thể đổi giữa các lần chạy; mục của demo đó ghi rõ phần nào cố định.

Log chỉ in mức `WARN`. Đổi `rootLogger.level` trong [log4j2.properties](src/main/resources/log4j2.properties) thành `INFO` để xem MiniCluster khởi động JobManager, TaskManager và slot.

## Bản đồ kiểu stream

Đọc code Flink dễ hơn nhiều khi biết mỗi hàm trả về kiểu stream nào. Kiểu stream quyết định hàm nào gọi tiếp được: chỉ `KeyedStream` mới có `reduce`, `sum` và keyed state; chỉ `WindowedStream` mới có `aggregate` theo window.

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

## Lộ trình

| # | Demo | Hàm | Câu hỏi demo trả lời |
| --- | --- | --- | --- |
| | **A. Khung job và xử lý từng record** | | |
| 00 | [JobSkeletonDemo](src/main/java/learn/flink/operators/JobSkeletonDemo.java) | `getExecutionEnvironment`, `fromData`, `print`, `execute`, `getExecutionPlan` | Code trong `main()` chạy lúc nào, record chạy lúc nào? |
| 01 | [MapDemo](src/main/java/learn/flink/operators/MapDemo.java) | `map`, `returns` | 1 vào 1 ra. Khi nào Flink cần `returns(...)`? |
| 02 | [FlatMapDemo](src/main/java/learn/flink/operators/FlatMapDemo.java) | `flatMap`, `Collector` | Một record sinh ra 0, 1 hay nhiều record? |
| 03 | [FilterDemo](src/main/java/learn/flink/operators/FilterDemo.java) | `filter` | Record nào đi tiếp? |
| 04 | [RichFunctionDemo](src/main/java/learn/flink/operators/RichFunctionDemo.java) | `RichMapFunction`, `open`, `close`, `getRuntimeContext` | Tạo kết nối, nạp bảng tra cứu ở đâu? |
| 05 | [ProcessFunctionDemo](src/main/java/learn/flink/operators/ProcessFunctionDemo.java) | `process`, `OutputTag`, `getSideOutput` | Tách một stream thành nhiều nhánh khác kiểu thế nào? |
| | **B. Key và state** | | |
| 06 | [KeyByDemo](src/main/java/learn/flink/operators/KeyByDemo.java) | `keyBy`, key group | Key nào đi tới subtask nào? |
| 07 | [ReduceDemo](src/main/java/learn/flink/operators/ReduceDemo.java) | `reduce` | Rolling reduce phát gì sau mỗi record? |
| 08 | [RollingAggregationDemo](src/main/java/learn/flink/operators/RollingAggregationDemo.java) | `sum`, `min`, `minBy`, `max`, `maxBy` | `max` khác `maxBy` ở đâu? |
| 09 | [KeyedStateDemo](src/main/java/learn/flink/operators/KeyedStateDemo.java) | `ValueState`, `ListState`, `MapState` | Mỗi key nhớ gì giữa các record? |
| | **C. Thời gian và window** | | |
| 10 | [WatermarkDemo](src/main/java/learn/flink/operators/WatermarkDemo.java) | `assignTimestampsAndWatermarks`, `WatermarkStrategy` | Event time đã tiến tới đâu? Record nào bị coi là trễ? |
| 11 | [TimerDemo](src/main/java/learn/flink/operators/TimerDemo.java) | `KeyedProcessFunction`, `registerEventTimeTimer`, `onTimer` | Làm sao phát hiện "không có dữ liệu trong 5 giây"? |
| 12 | [WindowAssignerDemo](src/main/java/learn/flink/operators/WindowAssignerDemo.java) | `window`, tumbling, sliding, session, `countWindow`, `windowAll` | Record rơi vào window nào? |
| 13 | [WindowFunctionDemo](src/main/java/learn/flink/operators/WindowFunctionDemo.java) | `reduce`, `aggregate`, `process` trên window | Window tính dần hay giữ hết record rồi mới tính? |
| 14 | [LateDataDemo](src/main/java/learn/flink/operators/LateDataDemo.java) | `allowedLateness`, `sideOutputLateData` | Record tới sau khi window đóng đi đâu? |
| | **D. Nhiều stream** | | |
| 15 | [UnionDemo](src/main/java/learn/flink/operators/UnionDemo.java) | `union` | Gộp các stream cùng kiểu thì thứ tự ra sao? |
| 16 | [ConnectDemo](src/main/java/learn/flink/operators/ConnectDemo.java) | `connect`, `KeyedCoProcessFunction` | Hai stream khác kiểu dùng chung state thế nào? |
| 17 | [BroadcastStateDemo](src/main/java/learn/flink/operators/BroadcastStateDemo.java) | `broadcast`, `BroadcastProcessFunction` | Đẩy rule mới tới mọi subtask khi job đang chạy thế nào? |
| 18 | [WindowJoinDemo](src/main/java/learn/flink/operators/WindowJoinDemo.java) | `join`, `where`, `equalTo`, `window`, `apply` | Ghép order với payment trong cùng window |
| 19 | [IntervalJoinDemo](src/main/java/learn/flink/operators/IntervalJoinDemo.java) | `intervalJoin`, `between` | Ghép theo khoảng thời gian tương đối |
| 20 | [CoGroupDemo](src/main/java/learn/flink/operators/CoGroupDemo.java) | `coGroup` | Viết outer join: order nào chưa thanh toán? |
| | **E. Phân phối record và gọi dịch vụ ngoài** | | |
| 21 | [PartitioningDemo](src/main/java/learn/flink/operators/PartitioningDemo.java) | `rebalance`, `rescale`, `shuffle`, `broadcast`, `global`, `forward`, `partitionCustom` | Record đi sang subtask downstream nào? |
| 22 | [AsyncIoDemo](src/main/java/learn/flink/operators/AsyncIoDemo.java) | `AsyncDataStream.orderedWait`, `unorderedWait`, `RichAsyncFunction` | Gọi DB/HTTP mà không chặn luồng xử lý thế nào? |

Hai file dùng chung: [Reading.java](src/main/java/learn/flink/operators/Reading.java) là POJO `deviceId, timestamp, speed` cho hầu hết demo. [PerRecordWatermarks.java](src/main/java/learn/flink/operators/PerRecordWatermarks.java) phát watermark sau mỗi record để output của các demo event time lặp lại được; mục 10 giải thích vì sao.

---

## A. Khung job và xử lý từng record

### 00. Khung một job

Mọi job DataStream có cùng năm phần: environment, source, transformation, sink và `execute`. Các lời gọi `fromData`, `map`, `print` chỉ thêm node vào graph. Record chỉ bắt đầu chạy khi gọi `env.execute(...)`. Vì vậy dòng "Đã dựng xong graph" in ra trước dòng `map đang chạy`.

```bash
./run.sh JobSkeletonDemo
```

```text
Đã dựng xong graph, chưa record nào chạy.
  map đang chạy với bike-01,1000,10
out> bike-01 t=1000 speed=10
  map đang chạy với bike-02,2000,25
out> bike-02 t=2000 speed=25
Job kết thúc sau 509 ms.
```

Thời gian ở dòng cuối thay đổi theo máy. `./run.sh JobSkeletonDemo --plan` in graph dạng JSON mà không chạy job. Mỗi node có `parallelism`, mỗi cạnh có `ship_strategy` như `FORWARD`, `HASH`, `REBALANCE`. Với job lớn, gọi `env.getExecutionPlan()` theo cách này là cách nhanh để thấy toàn bộ graph trước khi đọc code chi tiết.

### 01. map

`map` nhận một record và trả về đúng một record. Kiểu trả về có thể khác kiểu vào: dòng CSV `String` thành `Reading`, rồi `Reading` thành `Tuple2<String, Integer>`.

```bash
./run.sh MapDemo
```

```text
in> bike-01,1000,10
parsed> bike-01 t=1000 speed=10
projected> (bike-01,10)
in> bike-02,2000,25
parsed> bike-02 t=2000 speed=25
projected> (bike-02,25)
...
```

Ba operator chạy chung một thread vì cùng parallelism và nối nhau bằng `FORWARD` (operator chaining). Nhờ vậy một record đi hết `in → parsed → projected` trước khi record sau bắt đầu.

Lambda trả về `Tuple2` bị Java xóa tham số generic khi biên dịch, nên Flink không biết hai field là `String` và `Integer`. Chạy `./run.sh MapDemo --without-returns` để thấy lỗi bạn sẽ gặp trong code thật:

```text
InvalidTypesException: The return type of function 'main(MapDemo.java:31)' could not be determined automatically, due to type erasure. You can give type information hints by using the returns(...) method ...
```

Cách sửa là `.returns(Types.TUPLE(Types.STRING, Types.INT))`, hoặc viết function thành class `implements MapFunction<Reading, Tuple2<String, Integer>>`. Lambda trả về class cụ thể như `Reading` không cần gợi ý kiểu. [Type hints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/serialization/types_serialization/#type-hints-in-the-java-api)

### 02. flatMap

`flatMap` gọi `out.collect(...)` bao nhiêu lần thì sinh bấy nhiêu record. Batch hai reading sinh 2 record, dòng lỗi `bad-row` sinh 0 record ở nhánh `out`.

```bash
./run.sh FlatMapDemo
```

```text
in> bike-01,1000,10|bike-01,2000,20
out> bike-01 t=1000 speed=10
out> bike-01 t=2000 speed=20
parts> bike-01,1000,10
parts> bike-01,2000,20
in> bad-row
parts> bad-row
in> bike-02,3000,30
out> bike-02 t=3000 speed=30
parts> bike-02,3000,30
```

Nhánh `parts` viết cùng logic tách chuỗi bằng lambda. Lambda có tham số `Collector<String>` nên phải thêm `.returns(Types.STRING)`. Đây là lý do code lớn thường viết `flatMap` thành class riêng như `SplitBatch`.

### 03. filter

`filter` giữ record khi predicate trả về `true`. Record đi qua không bị sửa và giữ nguyên kiểu.

```bash
./run.sh FilterDemo
```

```text
in> bike-01 t=1000 speed=10
kept> bike-01 t=1000 speed=10
in> bike-01 t=2000 speed=-1
in> bike-02 t=3000 speed=250
in> bike-02 t=4000 speed=40
kept> bike-02 t=4000 speed=40
```

### 04. Rich function và vòng đời

Mỗi interface function có bản `Rich...` với `open()`, `close()` và `getRuntimeContext()`. `open()` chạy một lần cho mỗi subtask trước record đầu tiên. Code thật mở kết nối DB, tạo HTTP client, đăng ký metric hoặc lấy handle state ở đây. Field tạo trong `open()` đánh dấu `transient` vì function được serialize rồi gửi sang TaskManager, còn kết nối thì phải tạo lại tại chỗ.

```bash
./run.sh RichFunctionDemo
```

```text
open() subtask 2/2: nạp 3 owner
open() subtask 1/2: nạp 3 owner
enriched:2> bike-01 của An (subtask 2/2)
enriched:1> bike-02 của Binh (subtask 1/2)
enriched:2> bike-03 của Chi (subtask 2/2)
enriched:1> bike-04 của không rõ (subtask 1/2)
close() subtask 1/2
close() subtask 2/2
```

Có 2 lần `open()` vì operator có 2 subtask, không phải 4 lần theo số record. Source chạy parallelism 1 còn map chạy 2, nên Flink tự chèn `rebalance` để chia vòng record. Subtask nhận record đầu tiên được chọn ngẫu nhiên, nên cặp xe và subtask có thể đổi giữa các lần chạy.

### 05. ProcessFunction và side output

`process` là operator tổng quát nhất: hàm tự quyết định phát bao nhiêu record, phát vào nhánh chính bằng `out.collect` hay vào nhánh phụ bằng `ctx.output(tag, value)`. Mỗi nhánh phụ có kiểu riêng.

```mermaid
flowchart LR
    S["4 dòng CSV"] --> P["Route readings<br/>ProcessFunction"]
    P -->|"out.collect"| V["valid: Reading"]
    P -->|"ctx.output INVALID"| I["invalid: String"]
    P -->|"ctx.output TOO_FAST"| F["too-fast: Reading"]
```

```bash
./run.sh ProcessFunctionDemo
```

```text
valid> bike-01 t=1000 speed=10
invalid> bad-row
too-fast> bike-02 t=2000 speed=150
valid> bike-01 t=3000 speed=40
```

`new OutputTag<String>("invalid") {}` có cặp `{}` để tạo class con ẩn danh, nhờ đó Flink đọc được kiểu `String` lúc chạy. Bỏ `{}` thì bạn gặp lỗi type erasure giống mục 01. [Side outputs](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/side_output/)

---

## B. Key và state

### 06. keyBy

`keyBy` không đổi record. Nó quyết định subtask nào của operator kế tiếp nhận record: Flink băm key thành **key group** từ 0 đến `maxParallelism - 1`, rồi chia các key group thành dải liên tiếp cho từng subtask. Mọi record cùng key luôn tới cùng subtask, nên state và timer của key chỉ nằm ở một chỗ.

```mermaid
flowchart LR
    S["Source<br/>parallelism 1"] -->|"bike-03: key group 22"| T1["subtask 1/3<br/>key group 0–42"]
    S -->|"bike-01: 46, bike-04: 43"| T2["subtask 2/3<br/>key group 43–85"]
    S -->|"bike-02: 111"| T3["subtask 3/3<br/>key group 86–127"]
```

```bash
./run.sh KeyByDemo
```

```text
keyed:3> bike-02 t=2000 speed=20 | keyGroup=111 | tính trước: subtask 3/3 | thực nhận: subtask 3/3
keyed:2> bike-01 t=1000 speed=10 | keyGroup=46 | tính trước: subtask 2/3 | thực nhận: subtask 2/3
keyed:1> bike-03 t=3000 speed=30 | keyGroup=22 | tính trước: subtask 1/3 | thực nhận: subtask 1/3
keyed:3> bike-02 t=6000 speed=60 | keyGroup=111 | tính trước: subtask 3/3 | thực nhận: subtask 3/3
keyed:2> bike-01 t=4000 speed=40 | keyGroup=46 | tính trước: subtask 2/3 | thực nhận: subtask 2/3
keyed:2> bike-04 t=5000 speed=50 | keyGroup=43 | tính trước: subtask 2/3 | thực nhận: subtask 2/3
```

Thứ tự dòng giữa các subtask có thể đổi, còn key group và subtask của từng key thì cố định. Subtask 2 nhận hai xe, subtask 1 chỉ nhận một: với ít key, phân bố không đều là bình thường. Đó cũng là cách một "hot key" làm một subtask chậm hơn các subtask khác. Thử `--parallelism 2` để thấy key group giữ nguyên còn dải chia cho subtask thay đổi. Vì key group không đổi, Flink có thể đổi parallelism khi restore từ savepoint, miễn là giữ `maxParallelism`.

`keyBy` luôn là ranh giới network: operator trước và sau không chain với nhau. Trong job lớn, mỗi `keyBy` là một điểm record có thể đổi subtask.

### 07. reduce

`reduce` trên `KeyedStream` gộp record mới vào kết quả trước đó của cùng key và phát kết quả sau **mỗi** record. Kiểu vào và kiểu ra là một: `(T, T) -> T`. Record đầu tiên của mỗi key được phát nguyên trạng, hàm reduce chưa được gọi.

```bash
./run.sh ReduceDemo
```

```text
count> (bike-01,1)
count> (bike-02,1)
  reduce((bike-01,1), (bike-01,1))
count> (bike-01,2)
  reduce((bike-01,2), (bike-01,1))
count> (bike-01,3)
  reduce((bike-02,1), (bike-02,1))
count> (bike-02,2)
```

Mẫu `map(x -> (key, 1)).keyBy(...).reduce(cộng)` là word count, rất hay gặp trong code thật. Kết quả đang tích lũy được lưu trong keyed state, nên được checkpoint như state bạn tự khai báo.

### 08. sum, min, minBy, max, maxBy

Đây là các reduce dựng sẵn, chọn field bằng tên với POJO (`"speed"`) hoặc bằng vị trí với Tuple (`1`). Điểm dễ nhầm:

- `max("speed")` và `min("speed")` chỉ cập nhật field `speed`. Các field khác giữ giá trị của record **đầu tiên** của key.
- `maxBy("speed")` và `minBy("speed")` trả về **nguyên record** có giá trị lớn nhất hoặc nhỏ nhất.

```bash
./run.sh RollingAggregationDemo --agg max
./run.sh RollingAggregationDemo --agg maxBy
```

| Input | `max` | `maxBy` | `min` | `minBy` | `sum` |
| --- | --- | --- | --- | --- | --- |
| bike-01 t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=10 |
| bike-01 t=2000 speed=30 | **t=1000** speed=30 | t=2000 speed=30 | t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=40 |
| bike-02 t=2500 speed=50 | t=2500 speed=50 | t=2500 speed=50 | t=2500 speed=50 | t=2500 speed=50 | t=2500 speed=50 |
| bike-01 t=3000 speed=20 | t=1000 speed=30 | t=2000 speed=30 | t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=60 |
| bike-01 t=4000 speed=5 | t=1000 speed=30 | t=2000 speed=30 | **t=1000** speed=5 | t=4000 speed=5 | t=1000 speed=65 |

Dòng in đậm là record "lai" không có trong input: speed 30 đi kèm timestamp 1000. Nếu cần biết reading nào đạt giá trị lớn nhất, dùng `maxBy`.

### 09. Keyed state

Keyed state là biến do Flink quản lý. Mỗi key có một bản riêng và Flink lưu nó vào checkpoint. Handle state được tạo trong `open()` từ một descriptor gồm tên và kiểu. Khi `processElement` chạy, Flink tự trỏ handle vào bản state của key hiện tại, nên code không cần `Map<deviceId, ...>`.

| Loại | Dùng khi | Trong demo |
| --- | --- | --- |
| `ValueState<T>` | Một giá trị cho mỗi key | Số reading đã thấy |
| `ListState<T>` | Danh sách cho mỗi key | 3 tốc độ gần nhất |
| `MapState<K, V>` | Map cho mỗi key, đọc và ghi từng entry | Số reading theo dải `slow`, `normal`, `fast` |

```bash
./run.sh KeyedStateDemo
```

```text
state> bike-01 count=1 recent=[10] bands={slow=1}
state> bike-02 count=1 recent=[50] bands={fast=1}
state> bike-01 count=2 recent=[10, 25] bands={slow=1, normal=1}
state> bike-01 count=3 recent=[10, 25, 45] bands={slow=1, normal=1, fast=1}
state> bike-01 count=4 recent=[25, 45, 50] bands={slow=1, normal=1, fast=2}
state> bike-02 count=2 recent=[50, 15] bands={slow=1, fast=1}
```

`bike-02` bắt đầu lại từ `count=1` vì có bản state riêng. Khi đọc job lớn, tên trong descriptor (`"count"`, `"recent-speeds"`) cùng `uid(...)` của operator là thứ savepoint dùng để tìm lại state; đổi chúng thì mất state khi nâng cấp. Muốn state tự hết hạn, xem `StateTtlConfig`. [Working with State](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/)

---

## C. Thời gian và window

### 10. Watermark

`assignTimestampsAndWatermarks` làm hai việc: gắn event time cho từng record, và phát **watermark**. Watermark W có nghĩa là "Flink coi như sẽ không còn record nào có timestamp ≤ W". Window và event-time timer chỉ chạy khi watermark vượt mốc của chúng. `forBoundedOutOfOrderness(2s)` tính watermark bằng timestamp lớn nhất đã thấy trừ 2000 rồi trừ 1.

Input tới sai thứ tự: 1000, 4000, 3000, 9000, 7000, 5000, 12000. Mỗi dòng in watermark tại lúc record tới:

```bash
./run.sh WatermarkDemo
```

```text
wm> t=1000 | watermark lúc tới=-9223372036854775808
wm> t=4000 | watermark lúc tới=-1001
wm> t=3000 | watermark lúc tới=1999
wm> t=9000 | watermark lúc tới=1999
wm> t=7000 | watermark lúc tới=6999
wm> t=5000 | watermark lúc tới=6999 | TRỄ: timestamp ≤ watermark
wm> t=12000 | watermark lúc tới=6999
```

`3000` và `7000` tới sai thứ tự nhưng vẫn lớn hơn watermark, nên không trễ. `5000` tới sau khi watermark đã là 6999, nên bị coi là trễ: window chứa nó có thể đã phát kết quả.

Với `WatermarkStrategy.forBoundedOutOfOrderness` chuẩn, Flink phát watermark **định kỳ** mỗi 200 ms (`pipeline.auto-watermark-interval`), không phải sau từng record. Bảy record ở trên chạy xong trong vài mili giây:

```bash
./run.sh WatermarkDemo --strategy periodic                # mọi dòng: watermark lúc tới=-9223372036854775808
./run.sh WatermarkDemo --strategy periodic --sleep-ms 300 # giống hệt output per-record ở trên
```

Khi record tới cách nhau 300 ms, giống dữ liệu thật, bản định kỳ cho cùng kết quả với bản phát sau từng record. Đó là lý do các demo event time dùng [PerRecordWatermarks](src/main/java/learn/flink/operators/PerRecordWatermarks.java): giữ đúng công thức của `forBoundedOutOfOrderness` để output lặp lại được dù input rất nhỏ. Trong job thật, dùng `WatermarkStrategy.forBoundedOutOfOrderness(...)`, thường thêm `.withIdleness(...)` cho partition im lặng. [Generating Watermarks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/)

### 11. Timer

Trong `KeyedProcessFunction`, `ctx.timerService().registerEventTimeTimer(t)` hẹn Flink gọi `onTimer` khi watermark vượt `t`. Mỗi key có timer riêng. Timer đã hủy bằng `deleteEventTimeTimer` thì không chạy.

Bài toán: báo xe im lặng khi không có reading mới trong 5 giây event time. Mỗi reading hủy timer cũ của xe và đặt timer mới tại `timestamp + 5000`.

```bash
./run.sh TimerDemo
```

```text
timer> bike-01 t=1000 watermark=-9223372036854775808 | đặt timer 6000
timer> bike-01 t=2000 watermark=999 | hủy timer 6000 | đặt timer 7000
timer> bike-02 t=3000 watermark=1999 | đặt timer 8000
timer> bike-01 t=9000 watermark=2999 | hủy timer 7000 | đặt timer 14000
timer> bike-02 onTimer(8000) vì watermark=8999 → im lặng 5 s
timer> bike-01 onTimer(14000) vì watermark=9223372036854775807 → im lặng 5 s
```

Lần theo `bike-02`: timer 8000 chạy khi reading `bike-01 t=9000` đẩy watermark lên 8999, dù `bike-02` không có record mới. Timer 6000 và 7000 của `bike-01` không chạy vì đã bị hủy trước khi watermark vượt qua chúng. Timer 14000 chạy ở cuối vì source hết dữ liệu và watermark lên cực đại. Processing-time timer (`registerProcessingTimeTimer`) chạy theo đồng hồ máy thay vì watermark. [Process Function](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/process_function/)

### 12. Window assigner

Window assigner quyết định record rơi vào window nào. Window kiểu thời gian là khoảng `[start, end)` và phát kết quả khi watermark tới `end - 1`. Cùng input cho mọi kiểu: `bike-01` tại 1000, 4000, 12000, 13000, 27000 và `bike-02` tại 2000, 15000.

```bash
./run.sh WindowAssignerDemo --type tumbling   # sliding, session, count, all
```

| `--type` | Hàm | Output thật |
| --- | --- | --- |
| `tumbling` | `TumblingEventTimeWindows.of(10 s)` | `bike-01 [0, 10000) [1000, 4000]`, `[10000, 20000) [12000, 13000]`, `[20000, 30000) [27000]`; `bike-02 [0, 10000) [2000]`, `[10000, 20000) [15000]` |
| `sliding` | `SlidingEventTimeWindows.of(10 s, 5 s)` | Mỗi record vào 2 window, ví dụ `1000` ở `[-5000, 5000)` và `[0, 10000)` |
| `session` | `EventTimeSessionWindows.withGap(5 s)` | `bike-01 [1000, 9000)`, `[12000, 18000)`, `[27000, 32000)`: window kéo dài tới record cuối + 5 s |
| `count` | `countWindow(2)` | `bike-01 GlobalWindow [1000, 4000]`, `[12000, 13000]`; `bike-02 [2000, 15000]`. Reading `27000` không bao giờ được phát |
| `all` | `windowAll(Tumbling 10 s)` | `[0, 10000) [bike-01@1000, bike-02@2000, bike-01@4000]`: gộp mọi xe, chạy parallelism 1 |

Output đầy đủ với `--type tumbling`:

```text
tumbling> bike-01 [0, 10000) timestamps=[1000, 4000] | phát khi watermark=11999
tumbling> bike-02 [0, 10000) timestamps=[2000] | phát khi watermark=11999
tumbling> bike-01 [10000, 20000) timestamps=[12000, 13000] | phát khi watermark=26999
tumbling> bike-02 [10000, 20000) timestamps=[15000] | phát khi watermark=26999
tumbling> bike-01 [20000, 30000) timestamps=[27000] | phát khi watermark=9223372036854775807
```

Window `[0, 10000)` của cả hai xe phát cùng lúc khi reading `12000` của `bike-01` đẩy watermark lên 11999. Event time của một xe làm window của xe khác phát, vì watermark là của cả stream, không theo key. Count window không dùng thời gian, nên phần dư chưa đủ 2 record nằm trong state mãi mãi. Trong code thật, `windowAll` là điểm nghẽn vì không chạy song song được.

### 13. Window function

Sau `window(...)`, bạn chọn cách tính. Cùng input `bike-01` với tốc độ 10, 20, 30 trong `[0, 10000)` và 40 trong `[10000, 20000)`:

```bash
./run.sh WindowFunctionDemo --fn aggregate   # reduce, process, aggregate-process
```

```text
  add(t=1000) acc=(0,0) → (1,10)
  add(t=4000) acc=(1,10) → (2,30)
  add(t=7000) acc=(2,30) → (3,60)
  add(t=12000) acc=(0,0) → (1,40)
  getResult((3,60))
avg> 20.0
  getResult((1,40))
avg> 40.0
```

| `--fn` | Khi nào tính | State của window | Biết thông tin window? |
| --- | --- | --- | --- |
| `reduce` | Mỗi record tới: `reduce(fastest, next)` | Một giá trị, cùng kiểu với input | Không |
| `aggregate` | Mỗi record tới: `add`. Khi window phát: `getResult` | Một accumulator, kiểu tùy ý, ở đây `(count, sum)` | Không |
| `process` | Chỉ khi window phát: `process nhận 3 reading cùng lúc` | Mọi record của window | Có: `ctx.window()` |
| `aggregate-process` | `add` từng record, rồi `process` nhận đúng 1 kết quả | Một accumulator | Có |

`add(t=12000)` chạy trước `getResult((3,60))`: record `12000` vào window mới trước, rồi watermark 11999 phát sau record mới làm window cũ phát. Với window lớn hoặc nhiều record, ưu tiên `aggregate` hoặc `aggregate` + `ProcessWindowFunction` thay vì `process` thuần, vì `process` giữ mọi record trong state. [Window Functions](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/#window-functions)

### 14. Late data

Window `[0, 10000)` phát khi watermark tới 9999 và bị xóa khi watermark tới `9999 + allowedLateness`. Record trễ tới trước lúc xóa làm window phát lại. Record trễ hơn nữa đi vào side output nếu có `sideOutputLateData`; nếu không, Flink bỏ nó âm thầm và chỉ tăng metric `numLateRecordsDropped`.

Input: 1000, 4000, 12000, 7000, 18000, 8000, 25000.

```bash
./run.sh LateDataDemo                     # allowedLateness = 0
./run.sh LateDataDemo --lateness-ms 5000
```

| Lateness 0 | Lateness 5000 |
| --- | --- |
| `window> [0, 10000) [1000, 4000]` khi watermark 11999 | `window> [0, 10000) [1000, 4000]` khi watermark 11999 |
| `too-late> t=7000` | `window> [0, 10000) [1000, 4000, 7000]`: phát lại |
| `too-late> t=8000` | `too-late> t=8000`: watermark 17999 đã qua 14999, window đã bị xóa |
| `window> [10000, 20000) [12000, 18000]` | `window> [10000, 20000) [12000, 18000]` |
| `window> [20000, 30000) [25000]` | `window> [20000, 30000) [25000]` |

Khi dùng `allowedLateness`, downstream phải chịu được nhiều kết quả cho cùng một window, ví dụ ghi đè theo khóa `(deviceId, windowStart)` thay vì cộng dồn. [Allowed Lateness](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/#allowed-lateness)

---

## D. Nhiều stream

### 15. union

`union` gộp nhiều stream **cùng kiểu**. Không ghép cặp, không đổi record. Thứ tự bên trong mỗi stream được giữ, còn thứ tự xen kẽ giữa các stream thì không.

```bash
./run.sh UnionDemo
```

Hai lần chạy thật cho hai thứ tự khác nhau:

```text
all> truck-01 t=1200 speed=60          all> bike-01 t=1000 speed=10
all> bike-01 t=1000 speed=10           all> bike-02 t=2000 speed=20
all> bike-02 t=2000 speed=20           all> scooter-01 t=1500 speed=15
all> scooter-01 t=1500 speed=15        all> scooter-02 t=2500 speed=25
all> scooter-02 t=2500 speed=25        all> truck-01 t=1200 speed=60
```

`bike-01` luôn trước `bike-02`, `scooter-01` luôn trước `scooter-02`. Đừng viết logic dựa vào thứ tự giữa các nguồn; nếu cần thứ tự theo thời gian, dùng event time và window hoặc timer.

### 16. connect

`connect` nối hai stream có thể **khác kiểu** vào một operator có hai đầu vào. Function có hai phương thức, `processElement1` cho stream thứ nhất và `processElement2` cho stream thứ hai. Sau `keyBy` cho cả hai phía, hai phương thức dùng chung state của cùng key. Đây là mẫu "stream dữ liệu + stream cấu hình" hay gặp nhất.

```mermaid
flowchart LR
    R["Readings<br/>DataStream of Reading"] -->|"keyBy deviceId, processElement1"| C["Check speed against limit<br/>KeyedCoProcessFunction"]
    L["Speed limits<br/>DataStream of SpeedLimit"] -->|"keyBy deviceId, processElement2"| C
    C --- ST[("State của key<br/>limit, waiting")]
    C --> O["checked"]
```

```bash
./run.sh ConnectDemo
```

Flink không đảm bảo stream nào tới trước. Demo đệm reading vào `ListState` khi chưa có limit. Hai lần chạy thật:

```text
# Reading tới trước limit
checked> bike-01 t=1000 speed=40 | chưa có limit → đệm
checked> bike-01 nhận limit=30
checked> bike-01 t=1000 speed=40 | limit=30 → VƯỢT (lấy từ buffer)
checked> bike-02 t=2000 speed=20 | chưa có limit → đệm
checked> bike-02 nhận limit=30
checked> bike-02 t=2000 speed=20 | limit=30 → OK (lấy từ buffer)
checked> bike-01 t=3000 speed=25 | limit=30 → OK
checked> bike-02 t=4000 speed=35 | limit=30 → VƯỢT

# Limit tới trước reading
checked> bike-01 nhận limit=30
checked> bike-01 t=1000 speed=40 | limit=30 → VƯỢT
checked> bike-02 nhận limit=30
checked> bike-02 t=2000 speed=20 | limit=30 → OK
checked> bike-01 t=3000 speed=25 | limit=30 → OK
checked> bike-02 t=4000 speed=35 | limit=30 → VƯỢT
```

Kết luận OK/VƯỢT giống nhau ở cả hai lần nhờ buffer. Khi đọc code lớn có `connect`, hãy tìm xem nó xử lý trường hợp "phía kia chưa tới" thế nào.

### 17. Broadcast state

Khi mọi subtask đều cần cùng một rule, `connect` theo key không đủ vì rule không thuộc về key nào. `rules.broadcast(descriptor)` gửi mỗi rule tới **mọi** subtask. Mỗi subtask giữ một bản rule trong broadcast state, còn event vẫn được chia cho các subtask như bình thường.

```mermaid
flowchart LR
    R["Rules<br/>parallelism 1"] -->|"broadcast"| A1["Apply max-speed rule 1/2<br/>broadcast state"]
    R -->|"broadcast"| A2["Apply max-speed rule 2/2<br/>broadcast state"]
    E["Events<br/>parallelism 1"] -->|"rebalance"| A1
    E -->|"rebalance"| A2
```

Demo dùng `DataGeneratorSource` để dữ liệu tới dần theo thời gian thực: rule `max-speed=50` tới ngay, `max-speed=30` tới sau khoảng 2 giây, event tốc độ 40 tới 2 record mỗi giây.

```bash
./run.sh BroadcastStateDemo
```

```text
rule:2> subtask 2/2 | nhận rule max-speed=50
rule:1> subtask 1/2 | nhận rule max-speed=50
rule:2> subtask 2/2 | bike-01 t=0 speed=40 | max-speed=50 → OK
rule:1> subtask 1/2 | bike-02 t=500 speed=40 | max-speed=50 → OK
rule:2> subtask 2/2 | bike-01 t=1000 speed=40 | max-speed=50 → OK
rule:1> subtask 1/2 | bike-02 t=1500 speed=40 | max-speed=50 → OK
rule:1> subtask 1/2 | nhận rule max-speed=30
rule:2> subtask 2/2 | nhận rule max-speed=30
rule:2> subtask 2/2 | bike-01 t=2000 speed=40 | max-speed=30 → ALERT
rule:1> subtask 1/2 | bike-02 t=2500 speed=40 | max-speed=30 → ALERT
rule:2> subtask 2/2 | bike-01 t=3000 speed=40 | max-speed=30 → ALERT
rule:1> subtask 1/2 | bike-02 t=3500 speed=40 | max-speed=30 → ALERT
```

Mỗi rule xuất hiện hai lần, một lần ở mỗi subtask. Event nằm sát thời điểm rule tới, như `t=0` hoặc `t=2000`, có thể dùng rule cũ hoặc in `chưa có rule` ở lần chạy khác. Phía event chỉ được **đọc** broadcast state (`ReadOnlyContext`); chỉ `processBroadcastElement` được ghi, để mọi subtask giữ cùng nội dung. [Broadcast State Pattern](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/broadcast_state/)

### 18–20. Window join, interval join và coGroup

Ba demo dùng cùng dữ liệu order và payment để so sánh trực tiếp:

| Order | Payment |
| --- | --- |
| `o-1` t=1000 amount=100 | `o-1` t=2000 card |
| `o-2` t=3000 amount=50 | `o-2` t=11000 cash |
| `o-3` t=12000 amount=70 | `o-3` t=13000 card |

```bash
./run.sh WindowJoinDemo
./run.sh IntervalJoinDemo
./run.sh CoGroupDemo
```

**Window join** ghép cặp cùng key trong cùng window 10 giây, giống inner join. `o-2` mất vì order ở `[0, 10000)` còn payment ở `[10000, 20000)`:

```text
joined> o-1 amount=100 paid by card (order t=1000, payment t=2000)
joined> o-3 amount=70 paid by card (order t=12000, payment t=13000)
```

**Interval join** ghép khi `order.timestamp + 0 ≤ payment.timestamp ≤ order.timestamp + 10 s`. Mỗi order có khoảng chờ riêng, nên `o-2` ghép được:

```text
joined> o-1 amount=100 paid by card sau 1000 ms
joined> o-2 amount=50 paid by cash sau 8000 ms
joined> o-3 amount=70 paid by card sau 1000 ms
```

**coGroup** nhận toàn bộ order và payment của một key trong một window, kể cả khi một phía rỗng. Nhờ đó viết được outer join:

```text
cogroup> o-1 t=1000 paid by card
cogroup> o-2 t=3000 chưa có payment trong window
cogroup> o-3 t=12000 paid by card
cogroup> o-2 payment t=11000 không có order trong window
```

| | Window join | Interval join | coGroup |
| --- | --- | --- | --- |
| Lời gọi | `a.join(b).where().equalTo().window().apply()` | `a.keyBy().intervalJoin(b.keyBy()).between().process()` | `a.coGroup(b).where().equalTo().window().apply()` |
| Phát output | Khi window đóng | Ngay khi cặp thứ hai tới | Khi window đóng |
| Phía không có cặp | Bị bỏ | Bị bỏ | Hàm vẫn được gọi với Iterable rỗng |
| Hay dùng khi | Gom theo khung giờ cố định | "Sự kiện B xảy ra trong X phút sau A" | Left, right, full outer join |

Cả ba cần event time và watermark trên **cả hai** stream; watermark của operator join là watermark nhỏ hơn trong hai đầu vào. Các order và payment là Java `record`, Flink 1.20 serialize record như POJO. [Joining](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/joining/)

---

## E. Phân phối record và gọi dịch vụ ngoài

### 21. Partitioning

Partitioning quyết định record đi từ subtask upstream sang subtask downstream nào; record không đổi. Demo có upstream 2 subtask, mỗi subtask đọc một nửa dãy 1..8, và downstream 4 subtask. Thêm `| sort` để gom dòng theo subtask nhận.

```bash
./run.sh PartitioningDemo --strategy rescale | sort
```

```mermaid
flowchart LR
    subgraph rescale
        RU1["upstream 1/2"] --> RD1["downstream 1/4"]
        RU1 --> RD2["downstream 2/4"]
        RU2["upstream 2/2"] --> RD3["downstream 3/4"]
        RU2 --> RD4["downstream 4/4"]
    end
    subgraph rebalance
        BU1["upstream 1/2"] --> BD1["downstream 1/4"]
        BU1 --> BD2["downstream 2/4"]
        BU1 --> BD3["downstream 3/4"]
        BU1 --> BD4["downstream 4/4"]
        BU2["upstream 2/2"] --> BD1
        BU2 --> BD2
        BU2 --> BD3
        BU2 --> BD4
    end
```

| `--strategy` | Hàm | Kết quả thật |
| --- | --- | --- |
| `none` | Không gọi gì | Parallelism 2 → 4 nên Flink tự dùng rebalance: mỗi downstream nhận 2 record |
| `rebalance` | `rebalance()` | Round-robin qua cả 4 downstream. Điểm bắt đầu ngẫu nhiên |
| `rescale` | `rescale()` | Upstream 1/2 chỉ gửi tới downstream 1, 2; upstream 2/2 chỉ gửi tới 3, 4 |
| `shuffle` | `shuffle()` | Ngẫu nhiên; lần chạy thử có downstream 2 không nhận record nào |
| `broadcast` | `broadcast()` | Mỗi record tới cả 4 downstream: 32 dòng |
| `global` | `global()` | Cả 8 record tới downstream 1 |
| `keyBy` | `keyBy(n % 3)` | Key 0 và 1 cùng vào downstream 3, key 2 vào 4; downstream 1, 2 rỗng |
| `custom` | `partitionCustom((n, parts) -> n % parts, ...)` | `n=4, 8` → 1; `n=1, 5` → 2; `n=2, 6` → 3; `n=3, 7` → 4 |
| `forward` | `forward()` | Lỗi ngay khi dựng graph, xem dưới |

```text
UnsupportedOperationException: Forward partitioning does not allow change of parallelism. Upstream operation: Tag upstream subtask-2 parallelism: 2, downstream operation: Downstream-4 parallelism: 4 You must use another partitioning strategy, such as broadcast, rebalance, shuffle or global.
```

`forward` là kiểu mặc định giữa hai operator cùng parallelism, và là điều kiện để Flink chain chúng vào một thread. `rescale` chỉ trao đổi record trong nhóm subtask gần nhau nên ít kết nối network hơn `rebalance`. Trong code thật, `rebalance()` thường dùng sau một source bị lệch tải. [Physical Partitioning](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#physical-partitioning)

### 22. Async I/O

Gọi DB hoặc HTTP bên trong `map` làm thread của operator đứng chờ từng request. `AsyncDataStream` cho phép tối đa `capacity` request chạy song song trên mỗi subtask. Lookup giả lập trong demo mất 600, 300, 50 và 2000 ms cho bike-01 đến bike-04; timeout là 1 giây.

```bash
./run.sh AsyncIoDemo --mode unordered
./run.sh AsyncIoDemo --mode ordered
```

| `unorderedWait`: request nào xong trước thì phát trước | `orderedWait`: phát đúng thứ tự record vào |
| --- | --- |
| `bike-03 của Chi (lookup 50 ms)` | `bike-01 của An (lookup 600 ms)` |
| `bike-02 của Binh (lookup 300 ms)` | `bike-02 của Binh (lookup 300 ms)` |
| `bike-01 của An (lookup 600 ms)` | `bike-03 của Chi (lookup 50 ms)` |
| `bike-04 của ? (timeout sau 1000 ms)` | `bike-04 của ? (timeout sau 1000 ms)` |

`bike-04` chậm hơn timeout nên Flink gọi `timeout()`. Mặc định `timeout()` làm job lỗi; demo ghi đè để phát giá trị dự phòng. `orderedWait` giữ thứ tự nhưng kết quả nhanh phải chờ kết quả chậm phía trước. Với event time, `unorderedWait` vẫn không cho record vượt qua watermark. [Async I/O](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/asyncio/)

---

## Đọc một job lớn

1. **Tìm hai đầu.** Tìm `fromSource` hoặc `fromData` và `sinkTo` hoặc `print`, rồi `execute`. Muốn thấy toàn graph, gọi `env.getExecutionPlan()` như mục 00.
2. **Lần theo kiểu stream** bằng [bản đồ ở trên](#bản-đồ-kiểu-stream). Mỗi lần kiểu đổi `DataStream → KeyedStream → WindowedStream → DataStream` là một bước có ý nghĩa: chia theo key, gom theo thời gian, rồi phát kết quả.
3. **Đánh dấu ranh giới network**: `keyBy`, `rebalance`, `broadcast`, `rescale`, `global`, `partitionCustom` và mọi chỗ đổi parallelism. Ở đó record đổi subtask và operator không chain. Đây cũng là nơi hay thấy backpressure trong UI.
4. **Mở từng function class.** `Rich*` hoặc `*ProcessFunction`: đọc `open()` để biết state và client được tạo gì, `processElement` cho logic từng record, `onTimer` cho logic theo thời gian, `close()` để dọn dẹp.
5. **Liệt kê state**: descriptor nào, kiểu gì, thuộc operator có `uid` nào. Đó là dữ liệu nằm trong checkpoint và savepoint.
6. **Tìm thời gian**: `assignTimestampsAndWatermarks`, `window`, `registerEventTimeTimer`. Khi kết quả "không ra", kiểm tra watermark trước, như mục 10 đến 14.
7. **Tách metadata khỏi logic.** `name`, `uid`, `setParallelism`, `slotSharingGroup`, `disableChaining`, `startNewChain` ảnh hưởng tới cách job chạy và phục hồi, không đổi kết quả tính toán.

## Tự kiểm tra

1. `readings.map(r -> Tuple2.of(r.deviceId, r.speed)).keyBy(t -> t.f0)` báo `InvalidTypesException`. Sửa thế nào?
2. Code dùng `keyBy(deviceId).max("speed")` để tìm "reading nhanh nhất của mỗi xe" rồi in timestamp. Sai ở đâu?
3. Job có window 1 phút theo event time, nhưng chạy 10 phút vẫn không có output. Ba điều đầu tiên cần kiểm tra là gì?
4. Rule cấu hình áp dụng cho mọi thiết bị và thay đổi khi job đang chạy. Dùng `connect` + `keyBy` hay broadcast state?
5. Order và payment có thể lệch nhau qua mốc phút. Nên dùng window join hay interval join?

<details>
<summary>Đáp án</summary>

1. Thêm `.returns(Types.TUPLE(Types.STRING, Types.INT))` sau `map`, hoặc viết function thành class có kiểu generic rõ ràng (mục 01).
2. `max` chỉ cập nhật field `speed`; timestamp vẫn là của record đầu tiên của key. Dùng `maxBy("speed")` (mục 08).
3. Có `assignTimestampsAndWatermarks` chưa; timestamp lấy từ field nào, đơn vị mili giây hay giây; có partition hoặc subtask nguồn im lặng giữ watermark nhỏ nhất không, cần `withIdleness` (mục 10, 12).
4. Broadcast state: rule không thuộc về key nào và mọi subtask đều cần (mục 17).
5. Interval join: khoảng chờ tính theo từng order, không bị cắt bởi biên window cố định (mục 18, 19).

</details>
