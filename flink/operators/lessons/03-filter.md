# 03. filter: giữ hay bỏ record

[Mục lục](../README.md) · [← 02. flatMap](02-flatmap.md) · [04. Rich function →](04-rich-function.md)

> **Demo:** [FilterDemo.java](../src/main/java/learn/flink/operators/FilterDemo.java) · **Chạy:** `./run.sh FilterDemo` · **Thời gian:** 15 phút

## Bài toán

Cảm biến đôi khi gửi tốc độ vô lý: số âm, hoặc lớn hơn 200. Các bước tính trung bình phía sau sẽ sai nếu nhận những giá trị này. Ta chỉ giữ reading có tốc độ từ 0 tới 200.

| Reading vào | Tốc độ trong 0..200? | Giữ? |
| --- | --- | --- |
| `bike-01 t=1000 speed=10` | Có | Giữ |
| `bike-01 t=2000 speed=-1` | Không, âm | Bỏ |
| `bike-02 t=3000 speed=250` | Không, quá 200 | Bỏ |
| `bike-02 t=4000 speed=40` | Có | Giữ |

**Điều cần quan sát:** sau mỗi dòng `in>`, có hoặc không có dòng `kept>`; record được giữ giống hệt record vào.

## Khái niệm

`filter` gọi một hàm điều kiện (predicate) cho từng record. Hàm trả `true` thì record đi tiếp, trả `false` thì record bị bỏ.

```java
// FilterFunction<T>
boolean filter(T value) throws Exception;
```

```text
DataStream<Reading>  --filter(Reading -> boolean)-->  DataStream<Reading>
```

Hai đặc điểm:

- **Không đổi kiểu.** Vào `Reading`, ra `Reading`.
- **Không đổi nội dung.** Record đi tiếp chính là object ban đầu. Muốn vừa lọc vừa sửa, dùng `flatMap` ([bài 02](02-flatmap.md)).

## Đọc code

Mở [FilterDemo.java](../src/main/java/learn/flink/operators/FilterDemo.java):

- [Dòng 18–22](../src/main/java/learn/flink/operators/FilterDemo.java#L18-L22): bốn reading đầu vào, tạo bằng `Reading.of(...)`.
- [Dòng 23](../src/main/java/learn/flink/operators/FilterDemo.java#L23): in đầu vào với tiền tố `in`.
- [Dòng 25](../src/main/java/learn/flink/operators/FilterDemo.java#L25): `readings.filter(reading -> reading.speed >= 0 && reading.speed <= 200)`. Lambda nhận một `Reading` và trả về `boolean`.
- [Dòng 27](../src/main/java/learn/flink/operators/FilterDemo.java#L27): in record được giữ với tiền tố `kept`.

## Chạy và đọc kết quả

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

Hai dòng `in>` liền nhau ở giữa là hai record bị bỏ: không có `kept>` nào theo sau. Bốn record vào, hai record ra.

## Khi nào không nên dùng filter

`filter` bỏ record **không để lại dấu vết**. Với dữ liệu lỗi, bạn thường muốn biết có bao nhiêu record bị bỏ và chúng trông thế nào. Khi đó:

- Đếm số record bị bỏ bằng metric trong rich function ([bài 04](04-rich-function.md)).
- Hoặc đẩy record bị loại sang nhánh riêng bằng side output ([bài 05](05-process-function.md)) để ghi lại hoặc gửi cảnh báo.

## Lỗi hay gặp

- **Điều kiện biên sai.** `>` với `>=`, `&&` với `||` nhầm một ký tự là lọc sai toàn bộ dữ liệu, và job vẫn chạy bình thường nên khó phát hiện. Xem Thử thêm.
- **Exception trong predicate làm job dừng**, giống `map`. Ví dụ `reading.deviceId.startsWith("bike")` sẽ ném `NullPointerException` khi `deviceId` là `null`. Kiểm tra `null` trước khi gọi method.

## Trong code thật

[TelemetryJob dòng 62](../../src/main/java/learn/flink/TelemetryJob.java#L62) dùng đúng điều kiện này cho dữ liệu Kafka.

## Thử thêm

Đổi điều kiện ở [dòng 25](../src/main/java/learn/flink/operators/FilterDemo.java#L25) thành `reading -> reading.speed > 0`. Đoán xem record nào được giữ, rồi chạy để kiểm tra.

<details>
<summary>Đáp án</summary>

Giữ ba record: 10, 250 và 40. Điều kiện mới bỏ tốc độ âm nhưng quên giới hạn trên, nên 250 lọt qua:

```text
in> bike-01 t=1000 speed=10
kept> bike-01 t=1000 speed=10
in> bike-01 t=2000 speed=-1
in> bike-02 t=3000 speed=250
kept> bike-02 t=3000 speed=250
in> bike-02 t=4000 speed=40
kept> bike-02 t=4000 speed=40
```

Ngoài ra, tốc độ đúng bằng 0, khi xe đứng yên, cũng sẽ bị bỏ vì `0 > 0` là sai.

</details>

## Tài liệu

- [Operators: Filter](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#filter)

[Mục lục](../README.md) · [← 02. flatMap](02-flatmap.md) · [04. Rich function →](04-rich-function.md)
