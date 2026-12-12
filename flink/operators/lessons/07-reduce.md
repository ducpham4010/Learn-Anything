# 07. reduce: cộng dồn theo key

[Mục lục](../README.md) · [← 06. keyBy](06-keyby.md) · [08. sum, min, max, minBy, maxBy →](08-rolling-aggregation.md)

> **Demo:** [ReduceDemo.java](../src/main/java/learn/flink/operators/ReduceDemo.java) · **Chạy:** `./run.sh ReduceDemo` · **Thời gian:** 20 phút

## Bài toán

Đếm số reading của mỗi xe và cập nhật con số đó **ngay khi có reading mới**, không chờ dữ liệu hết (vì stream không bao giờ hết).

| Thứ tự | Reading vào | Kết quả mong muốn |
| --- | --- | --- |
| 1 | `bike-01` | `bike-01` đã có 1 reading |
| 2 | `bike-02` | `bike-02` đã có 1 reading |
| 3 | `bike-01` | `bike-01` đã có 2 reading |
| 4 | `bike-01` | `bike-01` đã có 3 reading |
| 5 | `bike-02` | `bike-02` đã có 2 reading |

**Điều cần quan sát:** mỗi reading vào sinh một kết quả mới; hàm `reduce` không được gọi cho reading đầu tiên của mỗi xe.

## Khái niệm

`reduce` trên `KeyedStream` gộp record mới vào **kết quả trước đó của cùng key**:

```java
// ReduceFunction<T>
T reduce(T accumulated, T next) throws Exception;
```

- **Kiểu vào và kiểu ra phải giống nhau**: `(T, T) -> T`.
- **Rolling**: phát kết quả sau **mỗi** record, không chờ.
- Flink giữ kết quả tích lũy của mỗi key trong **state**, nên nó được lưu vào checkpoint và không mất khi job restart.

Mẫu "đếm" quen thuộc, gọi là word count:

```text
Reading  --map-->  (deviceId, 1)  --keyBy(deviceId)-->  --reduce(a, b) = (a.f0, a.f1 + b.f1)-->  (deviceId, số đếm)
```

Biến mỗi record thành cặp `(key, 1)`, rồi cộng các số 1 lại theo key.

## Đọc code

Mở [ReduceDemo.java](../src/main/java/learn/flink/operators/ReduceDemo.java):

- [Dòng 29–30](../src/main/java/learn/flink/operators/ReduceDemo.java#L29-L30): `map` mỗi reading thành `Tuple2.of(deviceId, 1)`. Cần `.returns(...)` vì lambda trả về `Tuple2` ([bài 01](01-map.md#vì-sao-cần-returns-type-erasure)).
- [Dòng 31](../src/main/java/learn/flink/operators/ReduceDemo.java#L31): `keyBy(pair -> pair.f0)` gom theo `deviceId`.
- [Dòng 32–35](../src/main/java/learn/flink/operators/ReduceDemo.java#L32-L35): `reduce((accumulated, next) -> ...)`:
  - `accumulated` là kết quả trước đó của key này, `next` là record mới.
  - In dòng `reduce(...)` để thấy lúc hàm được gọi.
  - Trả về tuple mới với số đếm cộng thêm `next.f1`, tức là cộng 1.
- [Dòng 37](../src/main/java/learn/flink/operators/ReduceDemo.java#L37): in kết quả với tiền tố `count`.

## Chạy và đọc kết quả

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

Lần theo từng record:

| # | Record vào (sau map) | State của key trước | Gọi reduce? | Output | State sau |
| --- | --- | --- | --- | --- | --- |
| 1 | `(bike-01,1)` | chưa có | Không | `(bike-01,1)` | `(bike-01,1)` |
| 2 | `(bike-02,1)` | chưa có | Không | `(bike-02,1)` | `(bike-02,1)` |
| 3 | `(bike-01,1)` | `(bike-01,1)` | `reduce((bike-01,1), (bike-01,1))` | `(bike-01,2)` | `(bike-01,2)` |
| 4 | `(bike-01,1)` | `(bike-01,2)` | `reduce((bike-01,2), (bike-01,1))` | `(bike-01,3)` | `(bike-01,3)` |
| 5 | `(bike-02,1)` | `(bike-02,1)` | `reduce((bike-02,1), (bike-02,1))` | `(bike-02,2)` | `(bike-02,2)` |

- **Record đầu tiên của mỗi key** được phát nguyên trạng và trở thành state. Hàm reduce chưa có gì để gộp nên không được gọi.
- **Hai key có state riêng.** `bike-02` bắt đầu đếm lại từ 1, không bị ảnh hưởng bởi `bike-01`.
- **Dòng `reduce(...)` in trước dòng `count>`** vì Flink gọi hàm reduce trước, rồi mới phát kết quả.

## Lỗi hay gặp

- **Muốn kiểu ra khác kiểu vào.** Ví dụ muốn tính trung bình tốc độ (`Double`) từ `Reading`: `reduce` không làm được vì phải trả về `Reading`. Dùng `aggregate` trong window ([bài 13](13-window-function.md)) hoặc `KeyedProcessFunction` với state ([bài 09](09-keyed-state.md)).
- **Nghĩ rằng chỉ có một kết quả cuối.** Rolling reduce phát kết quả trung gian sau mỗi record. Nơi nhận phía sau, như database, phải ghi đè theo key thay vì cộng thêm, nếu không sẽ đếm trùng.
- **Gọi reduce trên stream chưa keyBy.** `DataStream` không có `reduce`; code không biên dịch được. `reduce` chỉ có trên `KeyedStream` và `WindowedStream`.

## Thử thêm

Thêm `Reading.of("bike-03", 6000, 50)` vào cuối danh sách đầu vào. Đoán dòng output mới, và hàm reduce có được gọi thêm lần nào không.

<details>
<summary>Đáp án</summary>

Thêm đúng một dòng `count> (bike-03,1)` ở cuối. Không có dòng `reduce(...)` mới vì đây là record đầu tiên của key `bike-03`.

</details>

## Tài liệu

- [Operators: Reduce](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#reduce)

[Mục lục](../README.md) · [← 06. keyBy](06-keyby.md) · [08. sum, min, max, minBy, maxBy →](08-rolling-aggregation.md)
