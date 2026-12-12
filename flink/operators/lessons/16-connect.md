# 16. connect: hai stream khác kiểu dùng chung state

[Mục lục](../README.md) · [← 15. union](15-union.md) · [17. Broadcast state →](17-broadcast-state.md)

> **Demo:** [ConnectDemo.java](../src/main/java/learn/flink/operators/ConnectDemo.java) · **Chạy:** `./run.sh ConnectDemo` · **Thời gian:** 30 phút

## Bài toán

Mỗi xe có giới hạn tốc độ riêng. Giới hạn được gửi qua một stream cấu hình, còn reading tới qua stream dữ liệu. Ta cần so mỗi reading với giới hạn của **đúng xe đó**.

| Stream | Kiểu | Dữ liệu |
| --- | --- | --- |
| Readings | `Reading` | `bike-01` 40, `bike-02` 20, `bike-01` 25, `bike-02` 35 |
| Speed limits | `SpeedLimit` | `bike-01` limit 30, `bike-02` limit 30 |

Hai stream **khác kiểu**, nên `union` không dùng được. Và reading có thể tới **trước** limit của xe đó.

**Điều cần quan sát:** kết luận OK hay VƯỢT giống nhau ở mọi lần chạy, dù thứ tự tới của hai stream khác nhau.

## Khái niệm

### connect

`connect` nối hai stream có thể khác kiểu vào **một bước có hai đầu vào**. Function có hai method, mỗi method xử lý một stream:

```java
// KeyedCoProcessFunction<KEY, IN1, IN2, OUT>
void processElement1(IN1 value, Context ctx, Collector<OUT> out);   // stream thứ nhất
void processElement2(IN2 value, Context ctx, Collector<OUT> out);   // stream thứ hai
```

Sau `connect`, gọi `keyBy` với **hai** key selector, mỗi cái cho một stream. Hai key phải cùng kiểu và cùng ý nghĩa, ở đây đều là `deviceId`. Nhờ vậy reading và limit của cùng một xe tới cùng một subtask và **dùng chung state** của key đó.

```mermaid
flowchart LR
    R["Readings<br/>DataStream of Reading"] -->|"keyBy deviceId, processElement1"| C["Check speed against limit<br/>KeyedCoProcessFunction"]
    L["Speed limits<br/>DataStream of SpeedLimit"] -->|"keyBy deviceId, processElement2"| C
    C --- ST[("State của key<br/>limit, waiting")]
    C --> O["checked"]
```

| | `union` | `connect` |
| --- | --- | --- |
| Số stream | Nhiều | Đúng hai |
| Kiểu | Phải giống nhau | Có thể khác |
| Xử lý | Một function cho mọi record | Hai method, mỗi stream một method |
| State chung | Không có sẵn | Có, sau `keyBy` |

### Không ai đảm bảo stream nào tới trước

Hai stream chạy độc lập. Reading `bike-01` có thể tới trước limit của `bike-01`. Nếu khi đó cứ so với "không có limit", kết quả sai. Cách xử lý trong demo: reading tới khi chưa có limit thì **đệm** vào `ListState`, chờ limit tới rồi xử lý.

## Đọc code

Mở [ConnectDemo.java](../src/main/java/learn/flink/operators/ConnectDemo.java):

- [Dòng 26](../src/main/java/learn/flink/operators/ConnectDemo.java#L26): `record SpeedLimit(String deviceId, int limit)`, kiểu của stream thứ hai.
- [Dòng 42–45](../src/main/java/learn/flink/operators/ConnectDemo.java#L42-L45): `readings.connect(limits)` rồi `.keyBy(reading -> reading.deviceId, limit -> limit.deviceId())` rồi `.process(new CheckAgainstLimit())`.
- [Dòng 53–54](../src/main/java/learn/flink/operators/ConnectDemo.java#L53-L54): hai state: `limit` (`ValueState<Integer>`) và `waiting` (`ListState<Reading>`).
- [Dòng 64–72](../src/main/java/learn/flink/operators/ConnectDemo.java#L64-L72): `processElement1` cho reading. Chưa có limit thì `waiting.add(reading)` và in `chưa có limit → đệm`. Có rồi thì so sánh ngay.
- [Dòng 76–83](../src/main/java/learn/flink/operators/ConnectDemo.java#L76-L83): `processElement2` cho limit. Lưu limit, rồi xử lý mọi reading đang đệm và `clear()` buffer.

## Chạy và đọc kết quả

```bash
./run.sh ConnectDemo
```

Chạy vài lần. Hai kiểu kết quả thật:

**Reading tới trước limit:**

```text
checked> bike-01 t=1000 speed=40 | chưa có limit → đệm
checked> bike-01 nhận limit=30
checked> bike-01 t=1000 speed=40 | limit=30 → VƯỢT (lấy từ buffer)
checked> bike-02 t=2000 speed=20 | chưa có limit → đệm
checked> bike-02 nhận limit=30
checked> bike-02 t=2000 speed=20 | limit=30 → OK (lấy từ buffer)
checked> bike-01 t=3000 speed=25 | limit=30 → OK
checked> bike-02 t=4000 speed=35 | limit=30 → VƯỢT
```

**Limit tới trước reading:**

```text
checked> bike-01 nhận limit=30
checked> bike-01 t=1000 speed=40 | limit=30 → VƯỢT
checked> bike-02 nhận limit=30
checked> bike-02 t=2000 speed=20 | limit=30 → OK
checked> bike-01 t=3000 speed=25 | limit=30 → OK
checked> bike-02 t=4000 speed=35 | limit=30 → VƯỢT
```

Lần theo `bike-01 t=1000 speed=40` ở kiểu thứ nhất:

1. Reading tới `processElement1`. State `limit` của `bike-01` là `null`, nên reading được thêm vào `waiting`.
2. Limit `bike-01 = 30` tới `processElement2`. Lưu `limit = 30`, đọc `waiting`, thấy reading 40, so sánh 40 > 30 thì in `VƯỢT (lấy từ buffer)`.
3. Reading sau `bike-01 t=3000` tới khi đã có limit, so sánh ngay: OK.

Ở cả hai kiểu, bốn kết luận giống hệt nhau: 40 VƯỢT, 20 OK, 25 OK, 35 VƯỢT. Buffer giúp kết quả đúng bất kể thứ tự tới.

## Lỗi hay gặp

- **Giả định stream cấu hình luôn tới trước.** Đây là lỗi phổ biến nhất với `connect`, và chỉ lộ ra thỉnh thoảng, ví dụ khi job restart. Khi đọc code có `connect`, luôn tìm xem nó xử lý trường hợp "phía kia chưa tới" thế nào.
- **Quên `keyBy` sau `connect`.** Không có `keyBy`, hai method không có state theo key, và reading với limit của cùng xe có thể ở hai subtask khác nhau.
- **Buffer không giới hạn.** Nếu limit của một xe không bao giờ tới, `waiting` lớn mãi. Code thật nên đặt timer ([bài 11](11-timer.md)) để dọn buffer sau một thời gian.

## Thử thêm

Câu hỏi: nếu stream limit gửi thêm `bike-01 limit 50` sau tất cả reading, các kết luận đã in có thay đổi không?

<details>
<summary>Đáp án</summary>

Không. Kết quả đã phát thì không sửa lại được. Limit mới chỉ áp dụng cho reading tới **sau** nó. Nếu cần biết reading nào được đánh giá theo limit nào, in kèm giá trị limit trong output như demo đang làm.

</details>

## Tài liệu

- [Operators: Connect, CoMap, CoFlatMap](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#connect)
- [Process Function: Low-level Joins](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/process_function/#low-level-joins)

[Mục lục](../README.md) · [← 15. union](15-union.md) · [17. Broadcast state →](17-broadcast-state.md)
