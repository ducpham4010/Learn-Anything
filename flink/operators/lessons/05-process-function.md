# 05. ProcessFunction và side output: tách một stream thành nhiều nhánh

[Mục lục](../README.md) · [← 04. Rich function](04-rich-function.md) · [06. keyBy →](06-keyby.md)

> **Demo:** [ProcessFunctionDemo.java](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java) · **Chạy:** `./run.sh ProcessFunctionDemo` · **Thời gian:** 25 phút

## Bài toán

Dữ liệu vào là chuỗi CSV. Ta muốn chia thành ba nhóm, và **không bỏ mất nhóm nào**:

| Nhóm | Điều kiện | Kiểu dữ liệu | Dùng để |
| --- | --- | --- | --- |
| `valid` | Parse được, tốc độ ≤ 100 | `Reading` | Tính toán tiếp |
| `invalid` | Không parse được | `String`, giữ nguyên chuỗi gốc | Ghi log, điều tra nguồn dữ liệu |
| `too-fast` | Parse được, tốc độ > 100 | `Reading` | Gửi cảnh báo |

Dùng ba lần `filter` thì mỗi record phải được parse ba lần, và nhóm `invalid` khác kiểu với hai nhóm còn lại. Ta cần một bước duy nhất đọc mỗi record một lần rồi gửi nó vào đúng nhánh.

**Điều cần quan sát:** mỗi record xuất hiện ở đúng một nhánh, và nhánh `invalid` có kiểu `String` khác hai nhánh kia.

## Khái niệm

### ProcessFunction

`process(...)` là bước xử lý **tổng quát nhất** cho stream chưa `keyBy`. Function nhận record, một `Context` và một `Collector`:

```java
// ProcessFunction<IN, OUT>
void processElement(IN value, Context ctx, Collector<OUT> out) throws Exception;
```

| Bên trong `processElement` | Làm gì |
| --- | --- |
| `out.collect(x)` | Phát `x` vào nhánh chính, 0 hay nhiều lần tùy ý như `flatMap` |
| `ctx.output(tag, x)` | Phát `x` vào nhánh phụ có tên `tag` |
| `ctx.timestamp()` | Event time của record ([bài 10](10-watermark.md)) |
| `ctx.timerService().currentWatermark()` | Watermark hiện tại ([bài 10](10-watermark.md)) |

Có thể xem `map`, `flatMap`, `filter` là các trường hợp đặc biệt của `process`. Gặp bài toán mà các hàm đơn giản không làm được, hãy nghĩ tới `process`. Bản cho stream đã `keyBy` là `KeyedProcessFunction`, có thêm state và timer ([bài 09](09-keyed-state.md), [11](11-timer.md)).

### Side output

**Side output** là nhánh phụ của một bước xử lý. Mỗi nhánh phụ có một `OutputTag<T>` gồm tên và kiểu dữ liệu riêng.

```mermaid
flowchart LR
    S["4 dòng CSV"] --> P["Route readings<br/>ProcessFunction"]
    P -->|"out.collect"| V["valid: Reading"]
    P -->|"ctx.output INVALID"| I["invalid: String"]
    P -->|"ctx.output TOO_FAST"| F["too-fast: Reading"]
```

Nhánh chính đọc như stream bình thường. Nhánh phụ lấy bằng `getSideOutput(tag)` trên kết quả của `process`.

## Đọc code

Mở [ProcessFunctionDemo.java](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java):

- [Dòng 20–21](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L20-L21): khai báo hai tag:

  ```java
  static final OutputTag<String> INVALID = new OutputTag<String>("invalid") {};
  static final OutputTag<Reading> TOO_FAST = new OutputTag<Reading>("too-fast") {};
  ```

  Cặp `{}` ở cuối tạo một **class con ẩn danh**. Nhờ đó kiểu `String` hay `Reading` được ghi vào class đã biên dịch, và Flink đọc lại được lúc chạy. Không có `{}`, kiểu bị xóa như ở [bài 01](01-map.md#vì-sao-cần-returns-type-erasure).
- [Dòng 27–32](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L27-L32): bốn chuỗi đi qua `.process(new RouteReadings())`. Kết quả có kiểu `SingleOutputStreamOperator<Reading>`.
- [Dòng 35](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L35): in nhánh chính.
- [Dòng 36–37](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L36-L37): `valid.getSideOutput(INVALID)` trả về `DataStream<String>`, `valid.getSideOutput(TOO_FAST)` trả về `DataStream<Reading>`.
- [Dòng 44–57](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L44-L57): `processElement`:
  - Parse lỗi thì `ctx.output(INVALID, line)` rồi `return` ([dòng 49](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L49)).
  - Tốc độ > 100 thì `ctx.output(TOO_FAST, reading)` ([dòng 53](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L53)).
  - Còn lại thì `out.collect(reading)` vào nhánh chính ([dòng 55](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L55)).

## Chạy và đọc kết quả

```bash
./run.sh ProcessFunctionDemo
```

```text
valid> bike-01 t=1000 speed=10
invalid> bad-row
too-fast> bike-02 t=2000 speed=150
valid> bike-01 t=3000 speed=40
```

| Đầu vào | Nhánh | Lý do |
| --- | --- | --- |
| `bike-01,1000,10` | `valid` | Parse được, 10 ≤ 100 |
| `bad-row` | `invalid` | Không đủ 3 field. Nhánh này giữ nguyên chuỗi gốc |
| `bike-02,2000,150` | `too-fast` | 150 > 100 |
| `bike-01,3000,40` | `valid` | Parse được, 40 ≤ 100 |

Mỗi record đi vào đúng một nhánh và được parse đúng một lần. Thứ tự output giống thứ tự đầu vào vì mọi bước chạy chung một thread.

## Lỗi hay gặp

**Quên `{}` khi tạo OutputTag.** Đổi [dòng 20](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L20) thành `new OutputTag<String>("invalid");`:

```text
Exception in thread "main" java.lang.ExceptionInInitializerError
Caused by: org.apache.flink.api.common.functions.InvalidTypesException: Could not determine TypeInformation for the OutputTag type. The most common reason is forgetting to make the OutputTag an anonymous inner class. It is also not possible to use generic type variables with OutputTags, such as 'Tuple2<A, B>'.
```

Thông báo nói thẳng nguyên nhân: "forgetting to make the OutputTag an anonymous inner class".

**Mất method `getSideOutput`.** Method này chỉ có trên `SingleOutputStreamOperator`, kiểu trả về của `process`. Gán kết quả vào biến kiểu `DataStream<Reading>` thì không gọi được `getSideOutput` nữa. Giữ kiểu biến là `SingleOutputStreamOperator`.

## Trong code thật

Side output hay dùng cho: record lỗi gửi tới "dead letter queue", cảnh báo tách khỏi luồng chính, và record tới trễ của window ([bài 14](14-late-data.md)). [TelemetryJob](../../src/main/java/learn/flink/TelemetryJob.java#L33) khai báo tag `LATE_READINGS` theo đúng mẫu `new OutputTag<...>("...") {}`.

## Thử thêm

1. Xóa `{}` ở [dòng 20](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L20), chạy lại để thấy lỗi ở trên, rồi hoàn tác.
2. Đoán: nếu thêm đầu vào `"bike-03,4000,100"`, record này vào nhánh nào?

<details>
<summary>Đáp án câu 2</summary>

Nhánh `valid`. Điều kiện ở [dòng 52](../src/main/java/learn/flink/operators/ProcessFunctionDemo.java#L52) là `reading.speed > 100`, mà `100 > 100` là sai. Đọc kỹ dấu so sánh ở các điều kiện biên.

</details>

## Tài liệu

- [Process Function](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/process_function/)
- [Side Outputs](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/side_output/)

[Mục lục](../README.md) · [← 04. Rich function](04-rich-function.md) · [06. keyBy →](06-keyby.md)
