# 01. map: một record vào, một record ra

[Mục lục](../README.md) · [← 00. Khung một job](00-job-skeleton.md) · [02. flatMap →](02-flatmap.md)

> **Demo:** [MapDemo.java](../src/main/java/learn/flink/operators/MapDemo.java) · **Chạy:** `./run.sh MapDemo` · **Thời gian:** 20 phút

## Bài toán

Dữ liệu tới dưới dạng chuỗi CSV. Chuỗi khó xử lý: muốn so sánh tốc độ phải cắt chuỗi, đổi sang số mỗi lần. Ta cần:

1. Biến mỗi chuỗi `"bike-01,1000,10"` thành object `Reading` có field `deviceId`, `timestamp`, `speed`.
2. Từ `Reading`, chỉ giữ hai giá trị `deviceId` và `speed` để gửi đi tiếp.

| Đầu vào | Sau bước 1 | Sau bước 2 |
| --- | --- | --- |
| `"bike-01,1000,10"` | `Reading(bike-01, 1000, 10)` | `(bike-01, 10)` |
| `"bike-02,2000,25"` | `Reading(bike-02, 2000, 25)` | `(bike-02, 25)` |
| `"bike-01,3000,40"` | `Reading(bike-01, 3000, 40)` | `(bike-01, 40)` |

**Điều cần quan sát:** mỗi record vào cho đúng một record ra; kiểu dữ liệu đổi qua từng bước; và lỗi bạn gặp khi Flink không biết kiểu dữ liệu.

## Khái niệm

`map` áp dụng một hàm lên **từng** record và phát ra **đúng một** record kết quả. Nó giống `stream().map()` trong Java hay `map()` trong Python, chỉ khác là chạy trên dữ liệu không bao giờ hết.

```text
DataStream<String>  --map(String -> Reading)-->  DataStream<Reading>  --map(Reading -> Tuple2)-->  DataStream<Tuple2<String, Integer>>
```

Function của `map` là interface `MapFunction<IN, OUT>` với một method duy nhất:

```java
OUT map(IN value) throws Exception;
```

`IN` là kiểu record vào, `OUT` là kiểu record ra. Có hai cách viết:

```java
// Cách 1: lambda, ngắn gọn. Demo dùng cách này.
lines.map(line -> Reading.parse(line));

// Cách 2: class riêng, dễ đọc khi logic dài, dễ viết unit test.
public static class ParseReading implements MapFunction<String, Reading> {
    @Override
    public Reading map(String line) {
        return Reading.parse(line);
    }
}
lines.map(new ParseReading());
```

```mermaid
flowchart LR
    S["fromData<br/>DataStream of String"] -->|"map: Reading.parse"| R["DataStream of Reading"]
    R -->|"map: Tuple2.of"| T["DataStream of Tuple2"]
    S --> P1["print in"]
    R --> P2["print parsed"]
    T --> P3["print projected"]
```

Một stream có thể có nhiều nơi nhận. Ở đây `lines` vừa được in (`print("in")`) vừa được `map` tiếp. Mỗi nơi nhận đều nhận đủ mọi record.

### Tuple2 là gì

`Tuple2<String, Integer>` là class của Flink chứa hai giá trị có kiểu khác nhau, truy cập bằng field `f0`, `f1`. Có sẵn `Tuple0` tới `Tuple25`. Tuple tiện khi cần gói vài giá trị mà không muốn viết class mới. `print` hiển thị tuple dạng `(bike-01,10)`.

## Đọc code

Mở [MapDemo.java](../src/main/java/learn/flink/operators/MapDemo.java):

- [Dòng 22](../src/main/java/learn/flink/operators/MapDemo.java#L22): tạo `DataStream<String>` gồm ba chuỗi CSV.
- [Dòng 23](../src/main/java/learn/flink/operators/MapDemo.java#L23): `lines.print("in")` in đầu vào để đối chiếu.
- [Dòng 26](../src/main/java/learn/flink/operators/MapDemo.java#L26): `lines.map(line -> Reading.parse(line))`. Lambda nhận một `String`, trả về một `Reading`. Kết quả là `DataStream<Reading>`.
- [Dòng 31](../src/main/java/learn/flink/operators/MapDemo.java#L31): `readings.map(reading -> Tuple2.of(reading.deviceId, reading.speed))` chọn hai field.
- [Dòng 33](../src/main/java/learn/flink/operators/MapDemo.java#L33): `.returns(Types.TUPLE(Types.STRING, Types.INT))` nói cho Flink biết kiểu kết quả là tuple gồm `String` và `Integer`. Phần [Type erasure](#vì-sao-cần-returns-type-erasure) bên dưới giải thích vì sao cần.

## Chạy và đọc kết quả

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
in> bike-01,3000,40
parsed> bike-01 t=3000 speed=40
projected> (bike-01,40)
```

Mỗi nhóm ba dòng là hành trình của một record: chuỗi gốc (`in`), sau map thứ nhất (`parsed`), sau map thứ hai (`projected`). Ba record vào, mỗi bước map ra đúng ba record.

Record đi hết ba bước rồi record sau mới bắt đầu, vì các bước được ghép chạy chung một thread (operator chaining, xem [bài 00](00-job-skeleton.md#chạy-và-đọc-kết-quả)).

## Vì sao cần returns: type erasure

Flink phải biết kiểu của mỗi record để **serialize** nó, tức là chuyển object thành byte để gửi qua mạng hay lưu vào state. Flink đọc kiểu từ signature của function.

Vấn đề là Java **xóa tham số generic khi biên dịch** (type erasure). Lambda `reading -> Tuple2.of(reading.deviceId, reading.speed)` sau khi biên dịch chỉ còn "trả về `Tuple2`", mất thông tin `<String, Integer>`. Flink không biết hai field là gì nên báo lỗi. Chạy thử:

```bash
./run.sh MapDemo --without-returns
```

```text
Exception in thread "main" org.apache.flink.api.common.functions.InvalidTypesException: The return type of function 'main(MapDemo.java:31)' could not be determined automatically, due to type erasure. You can give type information hints by using the returns(...) method on the result of the transformation call, or by letting your function implement the 'ResultTypeQueryable' interface.
Caused by: org.apache.flink.api.common.functions.InvalidTypesException: The generic type parameters of 'Tuple2' are missing. In many cases lambda methods don't provide enough information for automatic type extraction when Java generics are involved. ...
```

Lỗi xảy ra **khi dựng graph**, trước khi có record nào chạy. Thông báo chỉ đúng dòng 31 và gợi ý cách sửa.

| Lambda trả về | Cần `returns(...)`? | Lý do |
| --- | --- | --- |
| Class cụ thể: `Reading`, `String`, `Long` | Không | Kiểu không có tham số generic, không bị xóa |
| Kiểu generic: `Tuple2<...>`, `List<...>`, `Map<...>` | Có | Tham số generic bị xóa |
| Class `implements MapFunction<Reading, Tuple2<String, Integer>>` | Không | Signature của class giữ đủ thông tin generic |

## Lỗi hay gặp

**Record hỏng làm job dừng.** `map` bắt buộc trả về đúng một record, không có cách "bỏ qua". Nếu `Reading.parse` gặp chuỗi hỏng, exception làm cả job thất bại. Xem phần Thử thêm, câu 2.

Trên cluster thật có restart strategy, job sẽ khởi động lại, đọc lại đúng record hỏng đó, lại lỗi, cứ thế lặp. Muốn bỏ qua record hỏng, dùng `flatMap` ([bài 02](02-flatmap.md)) hoặc đẩy record hỏng sang side output ([bài 05](05-process-function.md)).

## Thử thêm

1. Chạy `./run.sh MapDemo --without-returns` và tìm trong thông báo lỗi số dòng gây lỗi.
2. Thêm chuỗi `"bike-03,abc,10"` vào cuối danh sách ở [dòng 22](../src/main/java/learn/flink/operators/MapDemo.java#L22). Đoán xem: ba record đầu có được in không? Job kết thúc thế nào?

<details>
<summary>Đáp án câu 2</summary>

Ba record đầu được xử lý và in bình thường. Tới `bike-03,abc,10`, `Long.parseLong("abc")` ném lỗi và job thất bại:

```text
in> bike-01,3000,40
parsed> bike-01 t=3000 speed=40
projected> (bike-01,40)
in> bike-03,abc,10
java.lang.NumberFormatException: For input string: "abc"
Exception in thread "main" org.apache.flink.runtime.client.JobExecutionException: Job execution failed.
Caused by: org.apache.flink.runtime.JobException: Recovery is suppressed by NoRestartBackoffTimeStrategy
Caused by: java.lang.NumberFormatException: For input string: "abc"
```

`NoRestartBackoffTimeStrategy` nghĩa là MiniCluster được cấu hình không tự restart, nên job dừng ngay. Khi đọc log lỗi Flink, kéo xuống dòng `Caused by:` cuối cùng để thấy nguyên nhân gốc.

</details>

## Tài liệu

- [Operators: Map](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#map)
- [Type hints trong Java API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/serialization/types_serialization/#type-hints-in-the-java-api)

[Mục lục](../README.md) · [← 00. Khung một job](00-job-skeleton.md) · [02. flatMap →](02-flatmap.md)
