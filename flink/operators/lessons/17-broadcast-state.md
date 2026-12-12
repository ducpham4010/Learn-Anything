# 17. Broadcast state: gửi rule tới mọi subtask

[Mục lục](../README.md) · [← 16. connect](16-connect.md) · [18. Join →](18-joins.md)

> **Demo:** [BroadcastStateDemo.java](../src/main/java/learn/flink/operators/BroadcastStateDemo.java) · **Chạy:** `./run.sh BroadcastStateDemo` · **Thời gian:** 30 phút

## Bài toán

Có một rule chung cho **mọi** xe: `max-speed`. Rule thay đổi khi job đang chạy: ban đầu 50, sau khoảng 2 giây giảm xuống 30. Mỗi reading cần được so với rule đang có hiệu lực. Job chạy 2 subtask, và subtask nào cũng nhận reading.

Khác [bài 16](16-connect.md): rule không thuộc về xe nào. Nếu `keyBy` theo `deviceId`, rule chỉ tới một subtask. Ta cần mỗi rule tới **tất cả** subtask.

Dữ liệu tới theo thời gian thật:

| Giây kể từ lúc chạy | Rule | Event |
| --- | --- | --- |
| 0 | `max-speed = 50` | `bike-01 t=0` |
| 0.5 – 1.5 | | 3 event, tốc độ 40 |
| 2 | `max-speed = 30` | `bike-01 t=2000` |
| 2.5 – 3.5 | | 3 event, tốc độ 40 |

**Điều cần quan sát:** mỗi rule được in hai lần, một lần ở mỗi subtask; kết luận đổi từ OK sang ALERT khi rule đổi.

## Khái niệm

### Broadcast

**Broadcast** gửi **mỗi** record của một stream tới **mọi** subtask của bước kế tiếp. Dùng cho stream nhỏ mà ai cũng cần: rule, cấu hình, danh sách đen.

```mermaid
flowchart LR
    R["Rules<br/>parallelism 1"] -->|"broadcast"| A1["Apply max-speed rule 1/2<br/>broadcast state"]
    R -->|"broadcast"| A2["Apply max-speed rule 2/2<br/>broadcast state"]
    E["Events<br/>parallelism 1"] -->|"rebalance"| A1
    E -->|"rebalance"| A2
```

Mỗi subtask lưu rule vào **broadcast state**, một `MapState` mà mọi subtask giữ bản giống nhau. Event vẫn được chia cho các subtask như thường.

### Ba bước dùng broadcast state

```java
// 1. Descriptor mô tả broadcast state: tên, kiểu key, kiểu value.
MapStateDescriptor<String, Integer> RULES = new MapStateDescriptor<>("rules", Types.STRING, Types.INT);

// 2. Biến stream rule thành BroadcastStream.
BroadcastStream<Tuple2<String, Integer>> rules = ruleStream.broadcast(RULES);

// 3. Nối stream event với BroadcastStream và xử lý.
events.connect(rules).process(new ApplyRule());
```

`BroadcastProcessFunction<IN, BROADCAST_IN, OUT>` có hai method:

| Method | Xử lý | Quyền với broadcast state |
| --- | --- | --- |
| `processElement(event, ReadOnlyContext, out)` | Event | **Chỉ đọc** |
| `processBroadcastElement(rule, Context, out)` | Rule | Đọc và ghi |

Vì sao phía event chỉ được đọc? Mỗi subtask nhận event khác nhau. Nếu event được ghi vào broadcast state, bản state của các subtask sẽ khác nhau. Chỉ rule, thứ mọi subtask cùng nhận, mới được ghi, nên mọi bản luôn giống nhau.

## Đọc code

Mở [BroadcastStateDemo.java](../src/main/java/learn/flink/operators/BroadcastStateDemo.java):

- [Dòng 28–29](../src/main/java/learn/flink/operators/BroadcastStateDemo.java#L28-L29): descriptor `RULES`: map từ tên rule sang giá trị.
- [Dòng 36–41](../src/main/java/learn/flink/operators/BroadcastStateDemo.java#L36-L41): hai `DataGeneratorSource` sinh dữ liệu theo nhịp thời gian thật để giả lập dữ liệu tới dần. Rule: 2 record, 0.5 record mỗi giây, tức 2 giây một rule. Event: 8 record, 2 record mỗi giây.
- [Dòng 43–45](../src/main/java/learn/flink/operators/BroadcastStateDemo.java#L43-L45): stream rule gọi `.broadcast(RULES)`.
- [Dòng 49–50](../src/main/java/learn/flink/operators/BroadcastStateDemo.java#L49-L50): `events.connect(rules).process(new ApplyRule())`. Bước này chạy 2 subtask theo `env.setParallelism(2)`.
- [Dòng 60–64](../src/main/java/learn/flink/operators/BroadcastStateDemo.java#L60-L64): `processElement` đọc `max-speed` từ broadcast state và so sánh.
- [Dòng 68–72](../src/main/java/learn/flink/operators/BroadcastStateDemo.java#L68-L72): `processBroadcastElement` ghi rule vào state bằng `put`.

## Chạy và đọc kết quả

```bash
./run.sh BroadcastStateDemo
```

Demo chạy khoảng 4 giây vì dữ liệu tới theo thời gian thật.

```text
rule:2> subtask 2/2 | nhận rule max-speed=50
rule:1> subtask 1/2 | nhận rule max-speed=50
rule:2> subtask 2/2 | bike-01 t=0 speed=40 | max-speed=50 → OK
rule:1> subtask 1/2 | bike-02 t=500 speed=40 | max-speed=50 → OK
rule:2> subtask 2/2 | bike-01 t=1000 speed=40 | max-speed=50 → OK
rule:1> subtask 1/2 | bike-02 t=1500 speed=40 | max-speed=50 → OK
rule:1> subtask 1/2 | nhận rule max-speed=30
rule:2> subtask 2/2 | nhận rule max-speed=30
rule:2> subtask 2/2 | bike-01 t=2000 speed=40 | max-speed=30 → ALERT
rule:1> subtask 1/2 | bike-02 t=2500 speed=40 | max-speed=30 → ALERT
rule:2> subtask 2/2 | bike-01 t=3000 speed=40 | max-speed=30 → ALERT
rule:1> subtask 1/2 | bike-02 t=3500 speed=40 | max-speed=30 → ALERT
```

- **Mỗi rule được nhận hai lần**, một lần ở mỗi subtask. Đó là broadcast.
- **Event chia xen kẽ** giữa hai subtask, nhưng subtask nào cũng có đủ rule để kiểm tra.
- **Rule mới có hiệu lực ngay** với event tới sau nó: từ `t=2000` kết luận đổi thành ALERT mà không cần dừng job.

Hai stream chạy độc lập, nên event nằm sát lúc rule tới có thể khác giữa các lần chạy. Ví dụ `t=0` có thể in `max-speed=null → chưa có rule`, hoặc `t=2000` có thể còn dùng limit 50. Đây cùng vấn đề thứ tự như [bài 16](16-connect.md#không-ai-đảm-bảo-stream-nào-tới-trước).

## Lỗi hay gặp

- **Dùng broadcast cho stream lớn.** Mỗi record được nhân bản tới mọi subtask. 1000 record với 100 subtask thành 100 000 lần xử lý. Chỉ broadcast dữ liệu nhỏ.
- **Mong event tới sau rule.** Không có đảm bảo nào. Cần xử lý trường hợp chưa có rule, như demo in `chưa có rule`, hoặc đệm event lại.
- **Tính toán khác nhau trong `processBroadcastElement` ở mỗi subtask**, ví dụ dùng giờ hệ thống hay số ngẫu nhiên. Bản state các subtask sẽ lệch nhau và kết quả không nhất quán.

## Thử thêm

Đổi `env.setParallelism(2)` thành `3`. Mỗi rule được in bao nhiêu lần?

<details>
<summary>Đáp án</summary>

Ba lần, một lần cho mỗi subtask. Một lần chạy thật:

```text
rule:2> subtask 2/3 | nhận rule max-speed=50
rule:1> subtask 1/3 | nhận rule max-speed=50
rule:3> subtask 3/3 | nhận rule max-speed=50
...
rule:1> subtask 1/3 | nhận rule max-speed=30
rule:2> subtask 2/3 | nhận rule max-speed=30
rule:3> subtask 3/3 | nhận rule max-speed=30
```

Event vẫn chỉ xuất hiện một lần, chia vòng cho ba subtask.

</details>

## Tài liệu

- [The Broadcast State Pattern](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/broadcast_state/)

[Mục lục](../README.md) · [← 16. connect](16-connect.md) · [18. Join →](18-joins.md)
