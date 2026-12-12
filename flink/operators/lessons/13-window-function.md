# 13. Window function: tính gì và tính lúc nào

[Mục lục](../README.md) · [← 12. Window assigner](12-window-assigner.md) · [14. Late data →](14-late-data.md)

> **Demo:** [WindowFunctionDemo.java](../src/main/java/learn/flink/operators/WindowFunctionDemo.java) · **Chạy:** `./run.sh WindowFunctionDemo --fn aggregate` · **Thời gian:** 30 phút

## Bài toán

[Bài 12](12-window-assigner.md) cắt stream thành các window. Giờ ta tính kết quả cho mỗi window: reading nhanh nhất, hoặc tốc độ trung bình. Có bốn cách viết, khác nhau ở chỗ **tính dần khi record tới** hay **giữ hết record rồi tính một lần**. Với window lớn, khác biệt này quyết định job dùng bao nhiêu bộ nhớ.

Đầu vào: bốn reading của `bike-01`, window tumbling 10 giây:

| Window | Reading | Tốc độ |
| --- | --- | --- |
| `[0, 10000)` | t=1000, 4000, 7000 | 10, 20, 30 → trung bình 20 |
| `[10000, 20000)` | t=12000 | 40 → trung bình 40 |

**Điều cần quan sát:** các dòng thụt lề cho biết Flink gọi hàm **lúc nào**: khi mỗi record tới, hay khi window phát.

## Khái niệm

| Cách | Hàm bạn viết | Khi nào được gọi | Window giữ gì trong state | Biết thông tin window? |
| --- | --- | --- | --- | --- |
| `reduce` | `ReduceFunction<T>`: `(T, T) -> T` | Mỗi record tới | Một giá trị cùng kiểu record | Không |
| `aggregate` | `AggregateFunction<IN, ACC, OUT>` | `add` mỗi record tới, `getResult` khi window phát | Một accumulator kiểu tùy ý | Không |
| `process` | `ProcessWindowFunction` | Chỉ khi window phát, nhận mọi record cùng lúc | **Mọi record** của window | Có: `ctx.window()` |
| `aggregate` + `process` | Cả hai ở trên | `add` mỗi record; `process` nhận đúng 1 kết quả khi phát | Một accumulator | Có |

### AggregateFunction

`AggregateFunction<IN, ACC, OUT>` có bốn method:

| Method | Làm gì | Trong demo |
| --- | --- | --- |
| `createAccumulator()` | Tạo accumulator rỗng cho window mới | `(0, 0)` nghĩa là (đếm, tổng) |
| `add(value, acc)` | Gộp một record vào accumulator | `(count + 1, sum + speed)` |
| `getResult(acc)` | Tính kết quả từ accumulator khi window phát | `sum / count` |
| `merge(a, b)` | Gộp hai accumulator, dùng cho session window khi hai phiên nhập lại | Cộng từng phần |

Accumulator `(count, sum)` khác kiểu với đầu vào `Reading` và đầu ra `Double`. Đó là điều `reduce` không làm được.

### Vì sao kết hợp aggregate với process

`aggregate` tiết kiệm bộ nhớ nhưng không biết window bắt đầu, kết thúc lúc nào. `process` biết thông tin window nhưng phải giữ mọi record. Truyền cả hai vào `aggregate(aggFn, processFn)` thì được cả hai ưu điểm: `aggregate` tính dần, rồi `process` nhận đúng một giá trị kết quả để gắn thông tin window.

## Đọc code

Mở [WindowFunctionDemo.java](../src/main/java/learn/flink/operators/WindowFunctionDemo.java):

- [Dòng 34–42](../src/main/java/learn/flink/operators/WindowFunctionDemo.java#L34-L42): tạo `WindowedStream<Reading, String, TimeWindow>`: gán event time, `keyBy`, window tumbling 10 giây.
- [Dòng 45–50](../src/main/java/learn/flink/operators/WindowFunctionDemo.java#L45-L50): `--fn reduce` giữ reading nhanh hơn trong hai reading.
- [Dòng 51](../src/main/java/learn/flink/operators/WindowFunctionDemo.java#L51): `--fn aggregate` dùng `AverageSpeed`.
- [Dòng 52](../src/main/java/learn/flink/operators/WindowFunctionDemo.java#L52): `--fn process` dùng `AverageInProcess`.
- [Dòng 53](../src/main/java/learn/flink/operators/WindowFunctionDemo.java#L53): `--fn aggregate-process` dùng `aggregate(new AverageSpeed(), new LabelWindow())`.
- [Dòng 61–84](../src/main/java/learn/flink/operators/WindowFunctionDemo.java#L61-L84): `AverageSpeed` với bốn method. `add` và `getResult` in ra để thấy lúc được gọi.
- [Dòng 86–99](../src/main/java/learn/flink/operators/WindowFunctionDemo.java#L86-L99): `AverageInProcess` duyệt toàn bộ `Iterable<Reading>` để tự tính trung bình.
- [Dòng 101–107](../src/main/java/learn/flink/operators/WindowFunctionDemo.java#L101-L107): `LabelWindow` nhận `Iterable<Double>` chỉ có một phần tử là kết quả của `AverageSpeed`.

## Chạy và đọc kết quả

### aggregate

```bash
./run.sh WindowFunctionDemo --fn aggregate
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

- `add` chạy **ngay khi mỗi record tới**. Window chỉ giữ một cặp `(count, sum)`, dù có 3 hay 3 triệu record.
- `add(t=12000)` bắt đầu từ `(0,0)`: record này thuộc window mới, nên có accumulator mới.
- `add(t=12000)` chạy **trước** `getResult((3,60))`. Record `12000` tới trước, được đưa vào window mới, rồi watermark 11999 phát sau nó mới làm window cũ phát ([bài 10](10-watermark.md#watermark-đi-trong-stream-như-một-phần-tử-đặc-biệt)).
- Output chỉ là `20.0`: `aggregate` không biết đây là window nào.

### process

```bash
./run.sh WindowFunctionDemo --fn process
```

```text
  process nhận 3 reading cùng lúc
process> bike-01 [0, 10000) avg=20.0
  process nhận 1 reading cùng lúc
process> bike-01 [10000, 20000) avg=40.0
```

Không có dòng nào khi record tới. Window giữ cả 3 reading trong state, tới lúc phát mới đưa hết cho `process`. Output có thông tin window.

### aggregate + process

```bash
./run.sh WindowFunctionDemo --fn aggregate-process
```

```text
  add(t=1000) acc=(0,0) → (1,10)
  add(t=4000) acc=(1,10) → (2,30)
  add(t=7000) acc=(2,30) → (3,60)
  add(t=12000) acc=(0,0) → (1,40)
  getResult((3,60))
labeled> bike-01 [0, 10000) avg=20.0
  getResult((1,40))
labeled> bike-01 [10000, 20000) avg=40.0
```

Tính dần như `aggregate`, kết quả có thông tin window như `process`.

### reduce

```bash
./run.sh WindowFunctionDemo --fn reduce
```

```text
  reduce(bike-01 t=1000 speed=10, bike-01 t=4000 speed=20)
  reduce(bike-01 t=4000 speed=20, bike-01 t=7000 speed=30)
fastest> bike-01 t=7000 speed=30
fastest> bike-01 t=12000 speed=40
```

`reduce` cũng tính dần. Window `[10000, 20000)` chỉ có một reading nên hàm reduce không được gọi, giống [bài 07](07-reduce.md).

## Chọn cách nào

- Kết quả cùng kiểu với record (max, min, record mới nhất): `reduce`.
- Kết quả khác kiểu (trung bình, đếm, tập hợp): `aggregate`.
- Cần thông tin window trong kết quả: `aggregate` + `process`.
- Cần **mọi** record cùng lúc, ví dụ sắp xếp hay tính trung vị: `process`, và chấp nhận state lớn.

## Trong code thật

[TelemetryJob dòng 78](../../src/main/java/learn/flink/TelemetryJob.java#L78) dùng `.aggregate(new SpeedTotals(), new FormatWindow())`: `SpeedTotals` tính (đếm, tổng), `FormatWindow` gắn `deviceId` và khoảng window vào kết quả. Đúng mẫu aggregate + process.

## Thử thêm

Đoán: với 1 triệu reading trong một window, mỗi cách giữ bao nhiêu giá trị trong state của window?

<details>
<summary>Đáp án</summary>

`reduce`: 1 reading. `aggregate` và `aggregate` + `process`: 1 accumulator `(count, sum)`. `process`: 1 triệu reading. Đó là lý do nên tránh `process` thuần cho window lớn.

</details>

## Tài liệu

- [Windows: Window Functions](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/#window-functions)

[Mục lục](../README.md) · [← 12. Window assigner](12-window-assigner.md) · [14. Late data →](14-late-data.md)
