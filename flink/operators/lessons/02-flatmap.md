# 02. flatMap: một record vào, không, một hay nhiều record ra

[Mục lục](../README.md) · [← 01. map](01-map.md) · [03. filter →](03-filter.md)

> **Demo:** [FlatMapDemo.java](../src/main/java/learn/flink/operators/FlatMapDemo.java) · **Chạy:** `./run.sh FlatMapDemo` · **Thời gian:** 20 phút

## Bài toán

Để tiết kiệm băng thông, thiết bị gom nhiều reading vào một message, ngăn cách bằng dấu `|`. Thỉnh thoảng message bị hỏng. Ta cần tách thành từng reading riêng và **bỏ qua** phần hỏng mà job không bị dừng.

| Message vào | Số reading hợp lệ | Số record ra mong muốn |
| --- | --- | --- |
| `bike-01,1000,10\|bike-01,2000,20` | 2 | 2 |
| `bad-row` | 0 | 0 |
| `bike-02,3000,30` | 1 | 1 |

`map` không làm được việc này vì nó luôn trả đúng một record. Ta cần một hàm cho phép trả về bao nhiêu record cũng được.

**Điều cần quan sát:** số dòng `out>` sau mỗi dòng `in>` lần lượt là 2, 0, 1.

## Khái niệm

`flatMap` gọi function cho từng record. Thay vì `return` một giá trị, function nhận một **`Collector`** và gọi `out.collect(...)` cho mỗi record muốn phát ra. Gọi 0 lần thì không có output, gọi 3 lần thì có 3 output.

```java
// FlatMapFunction<IN, OUT>
void flatMap(IN value, Collector<OUT> out) throws Exception;
```

```mermaid
flowchart LR
    B1["bike-01,1000,10|bike-01,2000,20"] -->|"collect 2 lần"| O1["2 Reading"]
    B2["bad-row"] -->|"collect 0 lần"| O2["không có output"]
    B3["bike-02,3000,30"] -->|"collect 1 lần"| O3["1 Reading"]
```

So sánh ba hàm xử lý từng record:

| Hàm | Số record ra cho mỗi record vào | Đổi kiểu được? | Dùng khi |
| --- | --- | --- | --- |
| `map` | Đúng 1 | Có | Biến đổi mỗi record |
| `filter` | 0 hoặc 1, chính record đó | Không | Giữ hoặc bỏ record |
| `flatMap` | 0, 1 hoặc nhiều | Có | Tách record, bỏ record hỏng, hoặc vừa biến đổi vừa lọc |

`flatMap` làm được mọi việc của `map` và `filter`. Tuy vậy, nên dùng `map` và `filter` khi đủ, vì người đọc code hiểu ngay ý định.

## Đọc code

Mở [FlatMapDemo.java](../src/main/java/learn/flink/operators/FlatMapDemo.java):

- [Dòng 22–25](../src/main/java/learn/flink/operators/FlatMapDemo.java#L22-L25): ba message đầu vào.
- [Dòng 28](../src/main/java/learn/flink/operators/FlatMapDemo.java#L28): `batches.flatMap(new SplitBatch())` dùng class riêng, in kết quả với tiền tố `out`.
- [Dòng 43–54](../src/main/java/learn/flink/operators/FlatMapDemo.java#L43-L54): class `SplitBatch implements FlatMapFunction<String, Reading>`:
  - `batch.split("\\|")` cắt chuỗi tại dấu `|`. Phải viết `\\|` vì `split` nhận biểu thức chính quy, trong đó `|` có nghĩa đặc biệt là "hoặc".
  - Với mỗi phần, thử `Reading.parse(part)`. Thành công thì gọi `out.collect(...)` ([dòng 48](../src/main/java/learn/flink/operators/FlatMapDemo.java#L48)).
  - Parse lỗi thì vào `catch` và **không** gọi `collect`. Phần hỏng sinh 0 output, job vẫn chạy tiếp.
- [Dòng 31–38](../src/main/java/learn/flink/operators/FlatMapDemo.java#L31-L38): cùng ý tưởng viết bằng lambda, chỉ tách chuỗi mà không parse, in với tiền tố `parts`. Lambda phải khai báo rõ kiểu tham số `(String batch, Collector<String> out)` và thêm `.returns(Types.STRING)` ở [dòng 36](../src/main/java/learn/flink/operators/FlatMapDemo.java#L36).

## Chạy và đọc kết quả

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

Lần theo từng message:

| Message | Nhánh `out` (SplitBatch) | Nhánh `parts` (lambda) | Giải thích |
| --- | --- | --- | --- |
| `bike-01,...\|bike-01,...` | 2 record `Reading` | 2 chuỗi | Tách được 2 phần, cả 2 parse thành công |
| `bad-row` | 0 record | 1 chuỗi `bad-row` | `SplitBatch` parse lỗi nên bỏ. Lambda không parse nên giữ nguyên |
| `bike-02,3000,30` | 1 record | 1 chuỗi | Không có `\|`, `split` trả về mảng 1 phần tử |

Nhánh `out` có 3 record từ 3 message: số record ra không cần bằng số record vào.

## Vì sao lambda flatMap cần returns

Lambda `(String batch, Collector<String> out) -> {...}` không có giá trị trả về. Flink phải đoán kiểu output từ tham số `Collector<String>`, nhưng tham số generic `<String>` bị Java xóa khi biên dịch ([type erasure](01-map.md#vì-sao-cần-returns-type-erasure)). Thiếu `.returns(Types.STRING)`, bạn gặp lỗi:

```text
InvalidTypesException: The return type of function 'main(FlatMapDemo.java:31)' could not be determined automatically, due to type erasure. ...
Caused by: InvalidTypesException: The generic type parameters of 'Collector' are missing. ...
```

Đây là lý do code thật thường viết `flatMap` thành class riêng như `SplitBatch`: class giữ đủ thông tin kiểu và không cần `returns`.

## Trong code thật

[TelemetryJob.ParseBatch](../../src/main/java/learn/flink/TelemetryJob.java#L102) làm đúng việc này với dữ liệu Kafka, thêm một counter metric `malformed_readings` để đếm số phần hỏng. Bỏ dữ liệu hỏng mà không đếm là mất dấu vết; luôn đếm hoặc ghi lại ở đâu đó. [Bài 05](05-process-function.md) chỉ cách giữ lại record hỏng bằng side output.

## Thử thêm

1. Xóa dòng `.returns(Types.STRING)` ở [dòng 36](../src/main/java/learn/flink/operators/FlatMapDemo.java#L36) và chạy lại để thấy lỗi.
2. Thêm message `"bike-03,4000,40|bike-03,5000,abc"` vào cuối danh sách đầu vào. Nhánh `out` và nhánh `parts` mỗi nhánh in thêm bao nhiêu dòng?

<details>
<summary>Đáp án câu 2</summary>

Nhánh `out` thêm 1 dòng vì phần thứ hai có tốc độ `abc` nên parse lỗi và bị bỏ. Nhánh `parts` thêm 2 dòng vì chỉ tách chuỗi:

```text
in> bike-03,4000,40|bike-03,5000,abc
out> bike-03 t=4000 speed=40
parts> bike-03,4000,40
parts> bike-03,5000,abc
```

`Integer.parseInt("abc")` ném `NumberFormatException`, là lớp con của `IllegalArgumentException`, nên khối `catch` trong `SplitBatch` bắt được.

</details>

## Tài liệu

- [Operators: FlatMap](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#flatmap)

[Mục lục](../README.md) · [← 01. map](01-map.md) · [03. filter →](03-filter.md)
