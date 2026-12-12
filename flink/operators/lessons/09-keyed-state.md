# 09. Keyed state: mỗi key nhớ gì giữa các record

[Mục lục](../README.md) · [← 08. sum, min, max, minBy, maxBy](08-rolling-aggregation.md) · [10. Watermark →](10-watermark.md)

> **Demo:** [KeyedStateDemo.java](../src/main/java/learn/flink/operators/KeyedStateDemo.java) · **Chạy:** `./run.sh KeyedStateDemo` · **Thời gian:** 30 phút

## Bài toán

Với mỗi xe, sau mỗi reading, ta muốn in ra ba thông tin:

| Thông tin | Ví dụ | Kiểu state phù hợp |
| --- | --- | --- |
| Đã nhận bao nhiêu reading | `count=3` | Một giá trị |
| 3 tốc độ gần nhất | `recent=[10, 25, 45]` | Một danh sách |
| Số reading theo dải tốc độ: `slow` < 20, `normal` 20–39, `fast` ≥ 40 | `bands={slow=1, normal=1, fast=1}` | Một map |

Để làm vậy, function phải **nhớ** thông tin từ các record trước. `reduce` ở [bài 07](07-reduce.md) chỉ nhớ được một giá trị cùng kiểu với record. Ta cần tự quản lý bộ nhớ.

**Điều cần quan sát:** mỗi xe có bộ nhớ riêng; `bike-02` không thấy dữ liệu của `bike-01`.

## Khái niệm

### Vì sao không dùng HashMap làm field

Cách nghĩ đầu tiên là thêm field `HashMap<String, Integer> counts` vào function. Cách này có ba vấn đề:

1. **Mất khi job restart.** Field Java không nằm trong checkpoint của Flink.
2. **Không chia lại được khi đổi parallelism.** Đổi từ 2 lên 4 subtask, Flink không biết phải chuyển phần nào của `HashMap` sang subtask nào.
3. **Phải tự quản lý theo key.** Code phải tự `get(deviceId)`, `put(deviceId, ...)` ở mọi chỗ.

**Keyed state** giải quyết cả ba. Đó là biến do Flink quản lý: được lưu vào checkpoint, được chia theo key group khi đổi parallelism ([bài 06](06-keyby.md#từ-key-tới-subtask-key-group)), và mỗi key tự động có một bản riêng.

### Ba loại state thường dùng

| Loại | Method chính | Dùng khi |
| --- | --- | --- |
| `ValueState<T>` | `value()` đọc, `update(v)` ghi, `clear()` xóa | Mỗi key nhớ một giá trị |
| `ListState<T>` | `get()` đọc tất cả, `add(v)` thêm, `update(list)` thay cả danh sách | Mỗi key nhớ một danh sách |
| `MapState<K, V>` | `get(k)`, `put(k, v)`, `contains(k)`, `remove(k)`, `entries()` | Mỗi key nhớ một map, đọc ghi từng entry |

### Descriptor, handle và key hiện tại

Tạo state gồm hai bước, thường trong `open()`:

1. Tạo **descriptor** mô tả state: tên và kiểu. Ví dụ `new ValueStateDescriptor<>("count", Integer.class)`.
2. Đưa descriptor cho `getRuntimeContext().getState(...)` để nhận **handle**, lưu vào field `transient`.

Handle không chứa dữ liệu của một key cố định. Khi `processElement` chạy cho record của `bike-01`, Flink tự trỏ handle vào bản state của `bike-01`. Record tiếp theo là `bike-02` thì cùng handle đó trỏ vào bản của `bike-02`. Code không cần viết `Map<deviceId, ...>`.

```mermaid
flowchart LR
    R1["record bike-01"] --> P["processElement<br/>key hiện tại do Flink đặt"]
    R2["record bike-02"] --> P
    P -->|"khi key = bike-01"| S1[("State của bike-01<br/>count, recent, bands")]
    P -->|"khi key = bike-02"| S2[("State của bike-02<br/>count, recent, bands")]
```

Keyed state chỉ dùng được **sau `keyBy`**, vì Flink cần biết key hiện tại là gì.

## Đọc code

Mở [KeyedStateDemo.java](../src/main/java/learn/flink/operators/KeyedStateDemo.java):

- [Dòng 45–46](../src/main/java/learn/flink/operators/KeyedStateDemo.java#L45-L46): `keyBy(deviceId)` rồi `process(new TrackDevice())`. `TrackDevice` là `KeyedProcessFunction`, bản `ProcessFunction` cho stream đã `keyBy`.
- [Dòng 56–58](../src/main/java/learn/flink/operators/KeyedStateDemo.java#L56-L58): ba handle state, đều `transient`.
- [Dòng 61–66](../src/main/java/learn/flink/operators/KeyedStateDemo.java#L61-L66): `open()` tạo ba state từ ba descriptor, tên `"count"`, `"recent-speeds"`, `"band-counts"`.
- [Dòng 71–73](../src/main/java/learn/flink/operators/KeyedStateDemo.java#L71-L73): `ValueState`. Lần đầu gặp một key, `count.value()` trả về `null`, nên bắt đầu từ 1.
- [Dòng 75–81](../src/main/java/learn/flink/operators/KeyedStateDemo.java#L75-L81): `ListState`. Đọc danh sách cũ, thêm tốc độ mới, bỏ phần tử cũ nhất nếu quá 3, rồi `update` cả danh sách.
- [Dòng 83–85](../src/main/java/learn/flink/operators/KeyedStateDemo.java#L83-L85): `MapState`. Tăng bộ đếm của dải tốc độ tương ứng.
- [Dòng 93](../src/main/java/learn/flink/operators/KeyedStateDemo.java#L93): `ctx.getCurrentKey()` trả về key đang xử lý, ở đây là `deviceId`.

## Chạy và đọc kết quả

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

| Reading vào | State của key đó sau khi xử lý | Ghi chú |
| --- | --- | --- |
| `bike-01` speed 10 | count 1, recent [10], slow 1 | Lần đầu: `value()` là `null` |
| `bike-02` speed 50 | count 1, recent [50], fast 1 | Key khác, state riêng, bắt đầu lại từ 1 |
| `bike-01` speed 25 | count 2, recent [10, 25], normal 1 | Đọc lại state cũ của `bike-01` |
| `bike-01` speed 45 | count 3, recent [10, 25, 45], fast 1 | Danh sách đủ 3 phần tử |
| `bike-01` speed 50 | count 4, recent [25, 45, 50], fast 2 | Bỏ 10, phần tử cũ nhất |
| `bike-02` speed 15 | count 2, recent [50, 15], slow 1 | Tiếp tục state của `bike-02` |

## Lỗi hay gặp

**Dùng keyed state trên stream chưa keyBy.** Ví dụ gọi `getRuntimeContext().getState(...)` trong `open()` của `RichFunctionDemo`, vốn không có `keyBy`:

```text
java.lang.NullPointerException: Keyed state 'x' with type VALUE can only be used on a 'keyed stream', i.e., after a 'keyBy()' operation.
```

**Đổi tên hoặc kiểu trong descriptor khi nâng cấp job.** Savepoint tìm lại state theo `uid` của operator và tên state. Đổi `"count"` thành `"counter"` thì Flink coi như state mới, số đếm cũ bị mất.

**State phình to mãi.** Mỗi key mới tạo thêm state. Với key không giới hạn như user ID, dùng `StateTtlConfig` để state tự hết hạn, hoặc xóa bằng `clear()` khi không cần nữa.

## Trong code thật

[TelemetryJob.CountByDevice](../../src/main/java/learn/flink/TelemetryJob.java#L125) dùng một `ValueState<Long>` tên `"event-count"` để đếm, giống phần `count` của demo. Đó là state được khôi phục trong bài checkpoint và savepoint của [khóa nhanh](../../README.md#3-phục-hồi-tự-động-từ-checkpoint).

## Thử thêm

Đổi [dòng 45](../src/main/java/learn/flink/operators/KeyedStateDemo.java#L45) thành `.keyBy(reading -> "all")` để mọi reading có chung một key. Đoán dòng output cuối cùng.

<details>
<summary>Đáp án</summary>

Mọi reading chia sẻ một bản state, nên số đếm chạy từ 1 tới 6:

```text
state> all count=1 recent=[10] bands={slow=1}
state> all count=2 recent=[10, 50] bands={slow=1, fast=1}
state> all count=3 recent=[10, 50, 25] bands={slow=1, normal=1, fast=1}
state> all count=4 recent=[50, 25, 45] bands={slow=1, normal=1, fast=2}
state> all count=5 recent=[25, 45, 50] bands={slow=1, normal=1, fast=3}
state> all count=6 recent=[45, 50, 15] bands={slow=2, normal=1, fast=3}
```

Một key duy nhất cũng nghĩa là mọi record dồn về một subtask, dù job chạy bao nhiêu subtask. Đây là trường hợp hot key cực đoan ở [bài 06](06-keyby.md).

</details>

## Tài liệu

- [Working with State](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/)
- [State Time-To-Live (TTL)](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/#state-time-to-live-ttl)

[Mục lục](../README.md) · [← 08. sum, min, max, minBy, maxBy](08-rolling-aggregation.md) · [10. Watermark →](10-watermark.md)
