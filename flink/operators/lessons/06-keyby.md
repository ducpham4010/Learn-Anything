# 06. keyBy: gom record theo key

[Mục lục](../README.md) · [← 05. ProcessFunction và side output](05-process-function.md) · [07. reduce →](07-reduce.md)

> **Demo:** [KeyByDemo.java](../src/main/java/learn/flink/operators/KeyByDemo.java) · **Chạy:** `./run.sh KeyByDemo` · **Thời gian:** 30 phút

## Bài toán

Ta muốn tính toán **theo từng xe**: đếm số reading của mỗi xe, tìm tốc độ cao nhất của mỗi xe. Job chạy 3 subtask song song. Nếu reading của `bike-01` rải rác ở cả 3 subtask, không subtask nào có đủ dữ liệu để đếm đúng.

Cần một cách đảm bảo: **mọi reading của cùng một xe luôn tới cùng một subtask**.

Đầu vào: 6 reading của 4 xe, `bike-01` và `bike-02` mỗi xe có 2 reading.

**Điều cần quan sát:** hai reading của `bike-01` có tới cùng một subtask không, và có đoán trước được subtask đó không.

## Khái niệm

### keyBy làm gì

`keyBy(keySelector)` không sửa record. Nó chỉ quyết định **subtask nào của bước kế tiếp** nhận record. Hàm `keySelector` lấy ra **key** của record, ở đây là `deviceId`:

```java
KeyedStream<Reading, String> byDevice = readings.keyBy(reading -> reading.deviceId);
//          kiểu record ─┘       └─ kiểu key
```

Hãy hình dung bưu điện có 3 quầy. Thư được chia theo mã bưu chính: cùng mã thì luôn vào cùng quầy. Một quầy có thể nhận nhiều mã, nhưng một mã không bao giờ bị chia cho hai quầy.

### Từ key tới subtask: key group

Flink không chia key trực tiếp cho subtask. Có hai bước:

1. **Key → key group.** Flink băm key thành một số từ 0 tới `maxParallelism - 1`, gọi là **key group**. Demo đặt `maxParallelism = 128`. Cùng key luôn cho cùng key group, bất kể job chạy bao nhiêu subtask.
2. **Key group → subtask.** 128 key group được chia thành các dải liên tiếp cho các subtask.

Với 3 subtask:

| Subtask | Dải key group | Key trong demo |
| --- | --- | --- |
| 1/3 | 0–42 | `bike-03` (22) |
| 2/3 | 43–85 | `bike-01` (46), `bike-04` (43) |
| 3/3 | 86–127 | `bike-02` (111) |

```mermaid
flowchart LR
    S["Source<br/>parallelism 1"] -->|"bike-03: key group 22"| T1["subtask 1/3<br/>key group 0–42"]
    S -->|"bike-01: 46, bike-04: 43"| T2["subtask 2/3<br/>key group 43–85"]
    S -->|"bike-02: 111"| T3["subtask 3/3<br/>key group 86–127"]
```

Vì sao cần bước trung gian? Khi đổi parallelism, ví dụ từ 3 lên 4 subtask, key group của mỗi key **không đổi**, chỉ dải chia cho subtask thay đổi. State của mỗi key cũng được lưu theo key group, nên Flink có thể chia lại state cho số subtask mới khi khôi phục từ savepoint. `maxParallelism` vì vậy là giới hạn trên: không thể chạy nhiều subtask hơn số key group.

### KeyedStream mở ra gì

Sau `keyBy`, kiểu đổi từ `DataStream` sang `KeyedStream`. Chỉ `KeyedStream` mới có:

- `reduce`, `sum`, `max`... theo key ([bài 07](07-reduce.md), [08](08-rolling-aggregation.md))
- `process(KeyedProcessFunction)` với state và timer theo key ([bài 09](09-keyed-state.md), [11](11-timer.md))
- `window(...)` theo key ([bài 12](12-window-assigner.md))

## Đọc code

Mở [KeyByDemo.java](../src/main/java/learn/flink/operators/KeyByDemo.java):

- [Dòng 25–26](../src/main/java/learn/flink/operators/KeyByDemo.java#L25-L26): parallelism lấy từ tham số `--parallelism`, mặc định 3. `maxParallelism` cố định 128.
- [Dòng 36](../src/main/java/learn/flink/operators/KeyByDemo.java#L36): `readings.keyBy(reading -> reading.deviceId)` trả về `KeyedStream<Reading, String>`.
- [Dòng 38](../src/main/java/learn/flink/operators/KeyByDemo.java#L38): sau `keyBy` là một `map` dùng `ShowSubtask` để in xem record tới subtask nào.
- [Dòng 43–57](../src/main/java/learn/flink/operators/KeyByDemo.java#L43-L57): `ShowSubtask` in hai thông tin để so sánh:
  - **Tính trước**: dùng chính công thức của Flink. `KeyGroupRangeAssignment.assignToKeyGroup` tính key group ([dòng 49](../src/main/java/learn/flink/operators/KeyByDemo.java#L49)), `computeOperatorIndexForKeyGroup` tính subtask từ key group ([dòng 50](../src/main/java/learn/flink/operators/KeyByDemo.java#L50)).
  - **Thực nhận**: subtask đang thật sự chạy hàm `map` này, lấy từ `getRuntimeContext()`.

## Chạy và đọc kết quả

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

Ba điều rút ra:

1. **Cùng key, cùng subtask.** Cả hai reading `bike-01` tới subtask 2, cả hai reading `bike-02` tới subtask 3.
2. **Đoán trước được.** Cột "tính trước" luôn khớp "thực nhận". Ánh xạ key → subtask là cố định, không ngẫu nhiên.
3. **Phân bố có thể không đều.** Subtask 2 nhận 2 xe, subtask 1 và 3 mỗi subtask 1 xe. Với ít key, chuyện này là bình thường. Nếu một key có lượng dữ liệu rất lớn, gọi là **hot key**, subtask chứa nó sẽ chậm hơn hẳn các subtask khác, gọi là **data skew**.

Ba subtask in song song nên **thứ tự dòng có thể khác** giữa các lần chạy. Key group và subtask của từng xe thì luôn giống nhau.

### Đổi parallelism

```bash
./run.sh KeyByDemo --parallelism 2
./run.sh KeyByDemo --parallelism 4
```

| Xe | Key group | Subtask khi p=2 | Subtask khi p=3 | Subtask khi p=4 |
| --- | --- | --- | --- | --- |
| `bike-01` | 46 | 1/2 | 2/3 | 2/4 |
| `bike-02` | 111 | 2/2 | 3/3 | 4/4 |
| `bike-03` | 22 | 1/2 | 1/3 | 1/4 |
| `bike-04` | 43 | 1/2 | 2/3 | 2/4 |

Key group không đổi theo parallelism; chỉ cách chia dải thay đổi. Với p=4, subtask 3/4 (key group 64–95) **không nhận record nào**: chạy nhiều subtask hơn số key thực tế không giúp gì.

## Lỗi hay gặp

- **Key không ổn định.** Key phải cho cùng kết quả `hashCode()` mỗi lần. Flink không cho dùng mảng làm key, hoặc POJO không override `hashCode()`. Đừng dùng giá trị ngẫu nhiên hay giờ hệ thống làm key.
- **Quên rằng keyBy gửi dữ liệu qua mạng.** Mỗi `keyBy` là một lần record có thể đổi subtask, tức là phải serialize và gửi qua mạng trên cluster thật. Bước trước và sau `keyBy` không thể ghép chung thread. Trong Flink UI, mỗi `keyBy` hiện thành một cạnh `HASH`.
- **Hot key.** Khi một subtask bận còn các subtask khác rảnh, kiểm tra phân bố key trước khi tăng parallelism.

## Trong code thật

[TelemetryJob dòng 70](../../src/main/java/learn/flink/TelemetryJob.java#L70) gọi `keyBy` một lần và dùng biến `byDevice` cho hai nhánh: đếm theo xe và window theo xe.

## Thử thêm

1. Chạy với `--parallelism 2` và `--parallelism 4`, đối chiếu với bảng ở trên.
2. Câu hỏi: job đang chạy parallelism 4 với `maxParallelism` 128. Muốn tăng lên 200 subtask có được không?

<details>
<summary>Đáp án câu 2</summary>

Không. Chỉ có 128 key group, nên tối đa 128 subtask nhận được key. Muốn vượt quá phải đổi `maxParallelism`, và đổi `maxParallelism` làm state trong savepoint cũ không khôi phục được. Vì vậy job production thường đặt `maxParallelism` đủ lớn ngay từ đầu.

</details>

## Tài liệu

- [Operators: KeyBy](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#keyby)
- [Keyed DataStream](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/#keyed-datastream)

[Mục lục](../README.md) · [← 05. ProcessFunction và side output](05-process-function.md) · [07. reduce →](07-reduce.md)
