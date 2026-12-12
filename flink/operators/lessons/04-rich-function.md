# 04. Rich function: open, close và getRuntimeContext

[Mục lục](../README.md) · [← 03. filter](03-filter.md) · [05. ProcessFunction và side output →](05-process-function.md)

> **Demo:** [RichFunctionDemo.java](../src/main/java/learn/flink/operators/RichFunctionDemo.java) · **Chạy:** `./run.sh RichFunctionDemo` · **Thời gian:** 25 phút

## Bài toán

Ta muốn gắn tên chủ xe vào mỗi reading. Bảng tra cứu "xe → chủ xe" nằm trong database. Nếu truy vấn database cho **mỗi** record, hệ thống sẽ rất chậm. Ta muốn nạp bảng **một lần** khi bắt đầu, dùng cho mọi record, và dọn dẹp khi kết thúc.

| Reading vào | Output mong muốn |
| --- | --- |
| `bike-01` | `bike-01 của An` |
| `bike-02` | `bike-02 của Binh` |
| `bike-03` | `bike-03 của Chi` |
| `bike-04` | `bike-04 của không rõ`: không có trong bảng |

**Điều cần quan sát:** `open()` chạy bao nhiêu lần, so với số record là 4.

## Khái niệm

### Function thường và rich function

Mỗi function có một bản "rich": `MapFunction` có `RichMapFunction`, `FlatMapFunction` có `RichFlatMapFunction`, `FilterFunction` có `RichFilterFunction`... Bản rich thêm ba thứ:

| Thêm gì | Dùng để |
| --- | --- |
| `open(OpenContext)` | Chạy **một lần** trước record đầu tiên: mở kết nối, nạp bảng tra cứu, tạo state, đăng ký metric |
| `close()` | Chạy một lần khi kết thúc: đóng kết nối, giải phóng tài nguyên |
| `getRuntimeContext()` | Lấy thông tin lúc chạy: đây là subtask số mấy, có bao nhiêu subtask, truy cập state ([bài 09](09-keyed-state.md)) và metric |

### Parallelism và subtask

Demo đặt `env.setParallelism(2)`. Nghĩa là bước `map` chạy **hai bản song song**, gọi là hai **subtask**. Mỗi subtask là một object function riêng, chạy trên thread riêng và xử lý một phần record. Trên cluster thật, các subtask có thể nằm trên những máy khác nhau.

`fromData` luôn chạy một subtask. Từ một subtask source sang hai subtask `map`, Flink tự chia record theo vòng (rebalance): record 1 cho subtask này, record 2 cho subtask kia.

```mermaid
flowchart LR
    S["Source<br/>1 subtask"] -->|"rebalance"| M1["Enrich with owner 1/2<br/>open() 1 lần"]
    S -->|"rebalance"| M2["Enrich with owner 2/2<br/>open() 1 lần"]
    M1 --> P1["print subtask 1/2"]
    M2 --> P2["print subtask 2/2"]
```

### Vòng đời của một function

```mermaid
sequenceDiagram
    participant C as main() trên client
    participant T as Một subtask trên TaskManager
    C->>C: new EnrichWithOwner()
    C->>T: env.execute gửi bản sao function đã serialize
    T->>T: open(): nạp bảng chủ xe
    loop Mỗi record tới subtask này
        T->>T: map(reading)
    end
    T->>T: close()
```

Function được tạo trong `main()`, rồi được **serialize** (chuyển thành byte) để gửi tới từng subtask. Vì vậy:

- Đừng tạo kết nối database trong constructor hay khi khai báo field: code đó chạy trên máy client, và kết nối không serialize được.
- Field tạo trong `open()` đánh dấu **`transient`** để Java bỏ qua chúng khi serialize. Mỗi subtask tự tạo lại trong `open()` của mình.

## Đọc code

Mở [RichFunctionDemo.java](../src/main/java/learn/flink/operators/RichFunctionDemo.java):

- [Dòng 23](../src/main/java/learn/flink/operators/RichFunctionDemo.java#L23): `env.setParallelism(2)`.
- [Dòng 30](../src/main/java/learn/flink/operators/RichFunctionDemo.java#L30): `.map(new EnrichWithOwner())` dùng object của class rich function.
- [Dòng 37](../src/main/java/learn/flink/operators/RichFunctionDemo.java#L37): `EnrichWithOwner extends RichMapFunction<Reading, String>`: vào `Reading`, ra `String`.
- [Dòng 39–40](../src/main/java/learn/flink/operators/RichFunctionDemo.java#L39-L40): hai field `transient`, chưa có giá trị khi function được gửi đi.
- [Dòng 43–48](../src/main/java/learn/flink/operators/RichFunctionDemo.java#L43-L48): `open()`:
  - `getRuntimeContext().getTaskInfo()` cho biết subtask hiện tại. `getIndexOfThisSubtask()` đếm từ 0, nên cộng 1 để in `1/2`, `2/2`.
  - `Map.of(...)` giả lập bảng nạp từ database.
- [Dòng 51–54](../src/main/java/learn/flink/operators/RichFunctionDemo.java#L51-L54): `map()` tra bảng cho từng record. `getOrDefault` trả về `"không rõ"` khi không tìm thấy.
- [Dòng 57–59](../src/main/java/learn/flink/operators/RichFunctionDemo.java#L57-L59): `close()` in thông báo. Code thật đóng kết nối ở đây.

## Chạy và đọc kết quả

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

- **Hai dòng `open()`**: một lần cho mỗi subtask, không phải bốn lần theo số record. Đó là lý do đặt việc tốn kém vào `open()`.
- **`enriched:2>`**: tiền tố `print` kèm số subtask. Số này khớp với `(subtask 2/2)` do function tự in.
- **Record chia xen kẽ** giữa hai subtask nhờ rebalance.
- **Hai dòng `close()`** ở cuối khi dữ liệu đã hết.

Hai subtask chạy song song trên hai thread, nên thứ tự dòng và việc xe nào vào subtask nào **có thể đổi** giữa các lần chạy. Cố định là: luôn 2 `open`, 4 dòng `enriched`, 2 `close`.

## Lỗi hay gặp

**Field không serialize được.** Nếu function có field thường (không `transient`) mà kiểu của field không serialize được, Flink báo lỗi ngay khi dựng graph. Ví dụ thêm `private final Object lock = new Object();` vào class:

```text
Exception in thread "main" org.apache.flink.api.common.InvalidProgramException: java.lang.Object@2b4c1d96 is not serializable. The object probably contains or references non serializable fields.
Caused by: java.io.NotSerializableException: java.lang.Object
```

Cách sửa: đánh dấu field là `transient` và tạo nó trong `open()`.

## Trong code thật

- [TelemetryJob.ParseBatch](../../src/main/java/learn/flink/TelemetryJob.java#L102): `open()` đăng ký counter metric `malformed_readings` bằng `getRuntimeContext().getMetricGroup().counter(...)`.
- [TelemetryJob.CountByDevice](../../src/main/java/learn/flink/TelemetryJob.java#L125): `open()` tạo handle state bằng `getRuntimeContext().getState(...)`.

Khi đọc một function class lớn, đọc `open()` trước: nó cho biết function phụ thuộc vào những gì.

## Thử thêm

Đổi [dòng 23](../src/main/java/learn/flink/operators/RichFunctionDemo.java#L23) thành `env.setParallelism(4)`. Có bao nhiêu dòng `open()`? Mỗi subtask nhận bao nhiêu record?

<details>
<summary>Đáp án</summary>

Bốn dòng `open()` và bốn dòng `close()`. Bốn record được chia vòng cho bốn subtask, mỗi subtask một record. Subtask nào nhận xe nào thay đổi giữa các lần chạy. Một lần chạy thật:

```text
open() subtask 1/4: nạp 3 owner
open() subtask 4/4: nạp 3 owner
open() subtask 3/4: nạp 3 owner
open() subtask 2/4: nạp 3 owner
enriched:2> bike-04 của không rõ (subtask 2/4)
enriched:3> bike-01 của An (subtask 3/4)
enriched:4> bike-02 của Binh (subtask 4/4)
enriched:1> bike-03 của Chi (subtask 1/4)
close() subtask 4/4
close() subtask 3/4
close() subtask 2/4
close() subtask 1/4
```

Bảng chủ xe được nạp 4 lần, mỗi subtask giữ một bản riêng trong bộ nhớ. Với bảng lớn, cần tính tới bộ nhớ nhân với parallelism.

</details>

## Tài liệu

- [User-Defined Functions: Rich functions](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/user_defined_functions/#rich-functions)
- [Parallel Execution](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/execution/parallel/)

[Mục lục](../README.md) · [← 03. filter](03-filter.md) · [05. ProcessFunction và side output →](05-process-function.md)
