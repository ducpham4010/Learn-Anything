# 10. Watermark: event time đã tiến tới đâu

[Mục lục](../README.md) · [← 09. Keyed state](09-keyed-state.md) · [11. Timer →](11-timer.md)

> **Demo:** [WatermarkDemo.java](../src/main/java/learn/flink/operators/WatermarkDemo.java) · **Chạy:** `./run.sh WatermarkDemo` · **Thời gian:** 30 phút

## Bài toán

Ta muốn tính tốc độ trung bình của mỗi xe trong từng khoảng 10 giây: từ giây 0 tới 10, từ 10 tới 20... Dữ liệu tới qua mạng di động nên **tới sai thứ tự**: reading đo ở giây thứ 3 có thể tới sau reading đo ở giây thứ 4.

Câu hỏi khó: **khi nào được phép tính kết quả cho khoảng 0–10 giây?** Chờ mãi thì không bao giờ có kết quả. Tính ngay khi thấy reading ở giây 10 thì có thể bỏ sót reading giây 7 tới muộn.

Đầu vào của demo, theo thứ tự tới: timestamp `1000, 4000, 3000, 9000, 7000, 5000, 12000`. Các reading `3000`, `7000`, `5000` tới sai thứ tự.

**Điều cần quan sát:** watermark ở mỗi record, và vì sao chỉ `5000` bị coi là trễ.

## Khái niệm

### Event time và processing time

| | Event time | Processing time |
| --- | --- | --- |
| Là gì | Thời điểm sự kiện xảy ra, ghi trong record | Giờ trên máy khi Flink xử lý record |
| Ví dụ | Reading đo lúc 10:00:03 | Flink nhận lúc 10:00:07 vì mạng chậm |
| Chạy lại dữ liệu cũ | Cho cùng kết quả | Cho kết quả khác |
| Cần gì thêm | Timestamp trong record và watermark | Không |

Khóa học dùng event time vì kết quả đúng và lặp lại được. Event time của `Reading` là field `timestamp`.

### Watermark

**Watermark** là một mốc event time mà Flink đi kèm vào stream. Watermark có giá trị W nghĩa là: "**từ giờ, Flink coi như sẽ không còn record nào có timestamp ≤ W**". Window và timer theo event time dựa vào watermark để biết khi nào được chạy:

- Window 0–10 giây phát kết quả khi watermark ≥ 9999 ([bài 12](12-window-assigner.md)).
- Record có timestamp ≤ watermark hiện tại là **record trễ**: phần tính toán của nó có thể đã đóng ([bài 14](14-late-data.md)).

Cách phổ biến để tạo watermark là `forBoundedOutOfOrderness(delay)`: "dữ liệu có thể tới trễ tối đa `delay`". Công thức:

```text
watermark = timestamp lớn nhất đã thấy - delay - 1
```

Demo dùng `delay = 2000` ms. Watermark luôn đi sau timestamp lớn nhất 2 giây, chừa chỗ cho reading tới trễ tối đa 2 giây.

Watermark chỉ đi lên, không bao giờ lùi. Record tới sai thứ tự có timestamp nhỏ không kéo watermark xuống.

### Watermark đi trong stream như một phần tử đặc biệt

```mermaid
flowchart LR
    A["t=1000"] --> B(["W=-1001"]) --> C["t=4000"] --> D(["W=1999"]) --> E["t=3000"] --> F["t=9000"] --> G(["W=6999"]) --> H["t=7000"] --> I["t=5000"] --> J["t=12000"] --> K(["W=9999"])
```

Ô vuông là record, ô bo tròn là watermark.

Watermark được chèn vào stream xen giữa các record và chảy qua các bước xử lý cùng với chúng. Sau `t=3000`, `t=7000`, `t=5000` không có watermark mới vì timestamp lớn nhất không tăng.

## Đọc code

Mở [WatermarkDemo.java](../src/main/java/learn/flink/operators/WatermarkDemo.java):

- [Dòng 33–38](../src/main/java/learn/flink/operators/WatermarkDemo.java#L33-L38): chọn chiến lược watermark:
  - `per-record` (mặc định): `PerRecordWatermarks.create(delay, ...)`, phát watermark sau mỗi record.
  - `periodic`: `WatermarkStrategy.forBoundedOutOfOrderness(delay)`, cách chuẩn của Flink.
  - Cả hai có `(reading, previous) -> reading.timestamp`: hàm lấy event time từ record.
- [Dòng 56](../src/main/java/learn/flink/operators/WatermarkDemo.java#L56): `.assignTimestampsAndWatermarks(strategy)` gắn timestamp và bắt đầu phát watermark.
- [Dòng 65–73](../src/main/java/learn/flink/operators/WatermarkDemo.java#L65-L73): `ShowWatermark` đọc `ctx.timerService().currentWatermark()`, tức watermark tại lúc record tới, và đánh dấu `TRỄ` khi `timestamp ≤ watermark`.
- [PerRecordWatermarks.java dòng 27–33](../src/main/java/learn/flink/operators/PerRecordWatermarks.java#L27-L33): giữ timestamp lớn nhất và phát `max - delay - 1` sau mỗi record, cùng công thức với `forBoundedOutOfOrderness`.

## Chạy và đọc kết quả

```bash
./run.sh WatermarkDemo
```

```text
wm> t=1000 | watermark lúc tới=-9223372036854775808
wm> t=4000 | watermark lúc tới=-1001
wm> t=3000 | watermark lúc tới=1999
wm> t=9000 | watermark lúc tới=1999
wm> t=7000 | watermark lúc tới=6999
wm> t=5000 | watermark lúc tới=6999 | TRỄ: timestamp ≤ watermark
wm> t=12000 | watermark lúc tới=6999
```

"Watermark lúc tới" là watermark **trước khi** record đó đi qua, tạo từ các record phía trước:

| Record | Max timestamp trước đó | Watermark lúc tới | Trễ? | Max sau record này |
| --- | --- | --- | --- | --- |
| `1000` | chưa có | `Long.MIN_VALUE` | Không | 1000 |
| `4000` | 1000 | 1000 − 2000 − 1 = **−1001** | Không | 4000 |
| `3000` | 4000 | **1999** | Không: 3000 > 1999 | 4000 |
| `9000` | 4000 | 1999 | Không | 9000 |
| `7000` | 9000 | **6999** | Không: 7000 > 6999 | 9000 |
| `5000` | 9000 | 6999 | **Có**: 5000 ≤ 6999 | 9000 |
| `12000` | 9000 | 6999 | Không | 12000 |

`3000` và `7000` tới sai thứ tự nhưng trong giới hạn 2 giây nên không trễ. `5000` tới sau `9000` tận 4 giây, vượt quá giới hạn nên bị coi là trễ.

### Đổi delay: đánh đổi giữa đầy đủ và nhanh

```bash
./run.sh WatermarkDemo --delay-ms 0
```

```text
wm> t=1000 | watermark lúc tới=-9223372036854775808
wm> t=4000 | watermark lúc tới=999
wm> t=3000 | watermark lúc tới=3999 | TRỄ: timestamp ≤ watermark
wm> t=9000 | watermark lúc tới=3999
wm> t=7000 | watermark lúc tới=8999 | TRỄ: timestamp ≤ watermark
wm> t=5000 | watermark lúc tới=8999 | TRỄ: timestamp ≤ watermark
wm> t=12000 | watermark lúc tới=8999
```

Không chừa thời gian chờ, cả ba record tới sai thứ tự đều trễ. Delay lớn thì ít record trễ hơn nhưng window phát kết quả chậm hơn. Chọn delay dựa trên độ trễ thực tế của dữ liệu.

### Vì sao demo dùng PerRecordWatermarks

Watermark chuẩn của Flink **không** phát sau mỗi record. Nó phát **định kỳ mỗi 200 ms** theo giờ máy, cấu hình bằng `pipeline.auto-watermark-interval`. Bảy record của demo chạy xong trong vài mili giây, trước lần phát đầu tiên:

```bash
./run.sh WatermarkDemo --strategy periodic
```

```text
wm> t=1000 | watermark lúc tới=-9223372036854775808
wm> t=4000 | watermark lúc tới=-9223372036854775808
...
wm> t=12000 | watermark lúc tới=-9223372036854775808
```

Mọi dòng đều là `Long.MIN_VALUE`. Cho record tới chậm như dữ liệu thật, mỗi record cách nhau 300 ms:

```bash
./run.sh WatermarkDemo --strategy periodic --sleep-ms 300
```

Output lúc này **giống hệt** output `per-record` ở trên. Với dữ liệu thật tới rải rác, hai cách cho cùng kết quả. Các demo dùng `PerRecordWatermarks` để output lặp lại được mà không phải chờ. **Trong job thật, dùng `WatermarkStrategy.forBoundedOutOfOrderness(...)`.**

## Lỗi hay gặp

**Quên `assignTimestampsAndWatermarks` khi dùng window event time.** Bỏ bước này trong `WindowAssignerDemo`:

```text
java.lang.RuntimeException: Record has Long.MIN_VALUE timestamp (= no timestamp marker). Is the time characteristic set to 'ProcessingTime', or did you forget to call 'DataStream.assignTimestampsAndWatermarks(...)'?
```

**Timestamp sai đơn vị.** Flink dùng mili giây. Nếu dữ liệu lưu giây, như `1760000001`, mà không nhân 1000, mọi window sẽ lệch hoàn toàn.

**Một nguồn im lặng giữ watermark đứng yên.** Khi một bước nhận dữ liệu từ nhiều nguồn hoặc nhiều partition, watermark của nó là watermark **nhỏ nhất** trong các nguồn. Một partition Kafka không có dữ liệu làm watermark không tăng, và window không bao giờ phát. Thêm `.withIdleness(Duration.ofSeconds(...))` vào strategy để bỏ qua nguồn im lặng.

## Trong code thật

[TelemetryJob dòng 64–68](../../src/main/java/learn/flink/TelemetryJob.java#L64-L68) dùng `forBoundedOutOfOrderness(Duration.ofSeconds(2))` với `withIdleness(Duration.ofSeconds(3))`, đúng mẫu khuyên dùng ở trên.

## Thử thêm

1. Chạy `--delay-ms 0` và đối chiếu với bảng ở trên.
2. Với delay 2000, cần thêm record nào vào cuối để record `12000` không còn là record có watermark lớn nhất? Watermark sẽ là bao nhiêu?

<details>
<summary>Đáp án câu 2</summary>

Thêm record có timestamp lớn hơn 12000, ví dụ `15000`. Lúc record này tới, watermark là 12000 − 2000 − 1 = **9999**, đủ để đóng window 0–10 giây. Đây là lý do một window chỉ phát kết quả khi có record **mới hơn** đẩy watermark qua cuối window.

</details>

## Tài liệu

- [Timely Stream Processing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/time/)
- [Generating Watermarks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/)

[Mục lục](../README.md) · [← 09. Keyed state](09-keyed-state.md) · [11. Timer →](11-timer.md)
