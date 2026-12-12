# 00. Khung một job Flink

[Mục lục](../README.md) · [01. map →](01-map.md)

> **Demo:** [JobSkeletonDemo.java](../src/main/java/learn/flink/operators/JobSkeletonDemo.java) · **Chạy:** `./run.sh JobSkeletonDemo` · **Thời gian:** 15 phút

## Bài toán

Có hai dòng CSV, mỗi dòng là một lần xe gửi tốc độ:

| Dòng | Ý nghĩa |
| --- | --- |
| `bike-01,1000,10` | Xe `bike-01`, tại giây thứ 1, tốc độ 10 |
| `bike-02,2000,25` | Xe `bike-02`, tại giây thứ 2, tốc độ 25 |

Ta muốn đọc từng dòng thành object `Reading` rồi in ra. Bài toán rất đơn giản, nhưng nó trả lời câu hỏi quan trọng nhất khi mới học Flink: **code trong `main()` chạy lúc nào, và dữ liệu chạy lúc nào?**

**Điều cần quan sát:** dòng `Đã dựng xong graph, chưa record nào chạy.` được in **trước** dòng `map đang chạy`, dù trong code lời gọi `map` nằm phía trên.

## Khái niệm

### Viết job Flink giống lắp đường ống rồi mới mở van

Với Java thông thường, `list.stream().map(...)` chạy ngay khi gọi. Flink thì khác. Các lời gọi `fromData`, `map`, `print` trong `main()` **không xử lý dữ liệu**. Chúng chỉ ghi lại "sẽ làm gì", giống như lắp các đoạn ống. Khi gọi `env.execute(...)`, Flink mới mở van cho dữ liệu chảy qua đường ống đó.

Đường ống này gọi là **job graph**: các bước xử lý (operator) và đường nối giữa chúng.

```mermaid
flowchart LR
    subgraph G1["Giai đoạn 1: main() dựng graph"]
        A["fromData"] --> B["map"] --> C["print"]
    end
    subgraph G2["Giai đoạn 2: Flink chạy graph"]
        D["Source: Two lines"] -->|"record"| E["Parse reading"] -->|"record"| F["Sink: Print readings"]
    end
    G1 -->|"env.execute"| G2
```

### Năm phần của mọi job

Mọi job DataStream, dù nhỏ như demo hay lớn hàng nghìn dòng, đều có năm phần:

| Phần | Code trong demo | Vai trò | Trong job thật |
| --- | --- | --- | --- |
| 1. Environment | `StreamExecutionEnvironment.getExecutionEnvironment()` | Nơi giữ graph và cấu hình chung | Như demo |
| 2. Source | `env.fromData(...)` | Tạo stream đầu tiên | `env.fromSource(kafkaSource, ...)` |
| 3. Transformation | `lines.map(...)` | Biến đổi dữ liệu. Mỗi lời gọi trả về một stream mới | `map`, `filter`, `keyBy`, `window`... |
| 4. Sink | `readings.print("out")` | Nơi dữ liệu đi ra | `sinkTo(kafkaSink)`, ghi database |
| 5. Execute | `env.execute("Job skeleton")` | Gửi graph cho Flink chạy | Như demo |

`getExecutionEnvironment()` tự biết mình đang chạy ở đâu. Chạy `main()` bằng lệnh `java` hoặc từ IDE, nó tạo một **MiniCluster** ngay trong JVM của bạn. Submit cùng file JAR bằng `flink run` lên cluster, nó trả về environment của cluster đó. Code không cần sửa gì.

### Stream có giới hạn và không giới hạn

`fromData("...", "...")` chỉ có hai record. Đọc hết, source báo "hết dữ liệu" và job tự kết thúc. Đây là source **có giới hạn** (bounded). Source Kafka trong job thật là **không giới hạn** (unbounded): job chạy mãi, chờ message mới, cho tới khi bạn dừng nó. Các demo dùng source có giới hạn để chạy xong trong vài giây.

## Đọc code

Mở [JobSkeletonDemo.java](../src/main/java/learn/flink/operators/JobSkeletonDemo.java):

- [Dòng 21](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L21): `getExecutionEnvironment()` tạo environment.
- [Dòng 22](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L22): `env.setParallelism(1)` cho mỗi bước chạy đúng một bản. [Bài 04](04-rich-function.md) giải thích chạy nhiều bản song song.
- [Dòng 25](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L25): `fromData(...)` tạo `DataStream<String>` gồm hai chuỗi. `.name("Two lines")` đặt tên cho bước này. Tên xuất hiện trong Flink UI, log và execution plan, giúp tìm đúng bước khi debug.
- [Dòng 28–31](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L28-L31): `lines.map(line -> {...})` khai báo bước biến mỗi chuỗi thành `Reading`. Lệnh `System.out.println` bên trong lambda **chưa chạy** ở dòng này; nó chỉ chạy khi có record đi qua.
- [Dòng 34](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L34): `print("out")` là sink in mỗi record ra màn hình, kèm tiền tố `out>`.
- [Dòng 36–39](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L36-L39): khi có tham số `--plan`, in graph dạng JSON rồi thoát mà không chạy job.
- [Dòng 41](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L41): in thông báo trước khi execute.
- [Dòng 43](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L43): `env.execute("Job skeleton")` gửi graph cho MiniCluster và **chờ** tới khi job kết thúc. Nó trả về `JobExecutionResult` chứa thông tin như thời gian chạy.

## Chạy và đọc kết quả

```bash
cd flink/operators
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

| Dòng output | Ai in ra | Khi nào |
| --- | --- | --- |
| `Đã dựng xong graph...` | `main()`, dòng 41 | Sau khi dựng graph, **trước** `execute` |
| `  map đang chạy với bike-01,...` | Lambda trong `map` | Khi record đầu tiên đi qua bước map |
| `out> bike-01 t=1000 speed=10` | Sink `print("out")` | Ngay sau map, cho cùng record đó |
| `  map đang chạy với bike-02,...` | Lambda trong `map` | Record thứ hai bắt đầu |
| `out> bike-02 t=2000 speed=25` | Sink `print("out")` | |
| `Job kết thúc sau 509 ms.` | `main()`, dòng 44 | Sau khi `execute` trả về. Số mili giây đổi theo máy |

Để ý thứ tự: record 1 đi hết `map → print` rồi record 2 mới bắt đầu. Ba bước source, map, print được Flink **ghép chung một thread** (gọi là operator chaining) vì chúng liền nhau và cùng parallelism. Record được chuyển thẳng từ bước này sang bước kia bằng lời gọi hàm, không qua mạng.

`bike-01 t=1000 speed=10` là kết quả của `Reading.toString()`. Xem [Reading là gì](../README.md#hai-file-dùng-chung-reading-và-perrecordwatermarks).

## Xem graph mà không chạy job

```bash
./run.sh JobSkeletonDemo --plan
```

```text
{
  "nodes" : [ {
    "id" : 1,
    "type" : "Source: Two lines",
    "pact" : "Data Source",
    "contents" : "Source: Two lines",
    "parallelism" : 1
  }, {
    "id" : 2,
    "type" : "Parse reading",
    "pact" : "Operator",
    "contents" : "Parse reading",
    "parallelism" : 1,
    "predecessors" : [ {
      "id" : 1,
      "ship_strategy" : "FORWARD",
      "side" : "second"
    } ]
  }, {
    "id" : 3,
    "type" : "Sink: Print readings",
    ...
```

Mỗi `node` là một bước, tên lấy từ `.name(...)`. `predecessors` cho biết bước này nhận dữ liệu từ bước nào. `ship_strategy` cho biết record được chuyển thế nào: `FORWARD` là chuyển thẳng sang bản tương ứng, `HASH` là chia theo key ([bài 06](06-keyby.md)), `REBALANCE` là chia vòng ([bài 19](19-partitioning.md)). Với job lớn, in plan là cách nhanh để thấy toàn bộ graph trước khi đọc code chi tiết.

## Lỗi hay gặp

- **Quên `env.execute(...)`.** Chương trình kết thúc bình thường, không báo lỗi, nhưng không record nào được xử lý. Nếu job "không làm gì cả", kiểm tra dòng này đầu tiên.
- **Nghĩ rằng `System.out.println` trong `map` chạy ngay.** Code bên trong function chạy khi có dữ liệu, trên TaskManager. Code bên ngoài function chạy một lần trong `main()`.
- **Tìm output của `print` sai chỗ trên cluster thật.** Trên cluster, `print` và `System.out` trong function ghi vào file log `.out` của TaskManager, không hiện ở terminal nơi bạn chạy `flink run`.

## Thử thêm

1. Thêm `// ` vào đầu [dòng 34](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L34) để bỏ sink `print`. Chạy lại. Lambda `map` còn chạy không?
2. Bỏ [dòng 22](../src/main/java/learn/flink/operators/JobSkeletonDemo.java#L22) `env.setParallelism(1)`. Tiền tố `out>` thay đổi thế nào?

Nhớ hoàn tác các thay đổi sau khi thử.

<details>
<summary>Đáp án</summary>

1. Lambda `map` vẫn chạy hai lần nhưng không có dòng `out>` nào. Job vẫn kết thúc bình thường. Một nhánh không có sink vẫn được Flink chạy.

```text
Đã dựng xong graph, chưa record nào chạy.
  map đang chạy với bike-01,1000,10
  map đang chạy với bike-02,2000,25
Job kết thúc sau 483 ms.
```

2. Tiền tố có thêm số subtask, ví dụ `out:5>` và `out:6>`. Không đặt parallelism, MiniCluster dùng số nhân CPU của máy, nên số này khác nhau giữa các máy và các lần chạy. Đó là lý do mọi demo đều đặt parallelism cố định.

```text
out:5> bike-01 t=1000 speed=10
out:6> bike-02 t=2000 speed=25
```

</details>

## Tài liệu

- [DataStream API: anatomy of a Flink program](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/#anatomy-of-a-flink-program)
- [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/)

[Mục lục](../README.md) · [01. map →](01-map.md)
