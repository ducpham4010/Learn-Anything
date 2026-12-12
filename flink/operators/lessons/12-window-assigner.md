# 12. Window assigner: record rơi vào window nào

[Mục lục](../README.md) · [← 11. Timer](11-timer.md) · [13. Window function →](13-window-function.md)

> **Demo:** [WindowAssignerDemo.java](../src/main/java/learn/flink/operators/WindowAssignerDemo.java) · **Chạy:** `./run.sh WindowAssignerDemo --type tumbling` · **Thời gian:** 30 phút

## Bài toán

Stream không bao giờ hết, nên không thể hỏi "tốc độ trung bình của bike-01 là bao nhiêu". Câu hỏi có nghĩa là "tốc độ trung bình của bike-01 **trong mỗi 10 giây**" hoặc "**trong mỗi chuyến đi**". **Window** cắt stream vô tận thành các phần hữu hạn để tính toán.

Bài này so sánh năm cách cắt trên cùng dữ liệu:

```text
giây         0              5              10             15             20             25             30
bike-01         1        4                       12 13                                        27
bike-02            2                                      15
```

| Xe | Timestamp (ms) |
| --- | --- |
| `bike-01` | 1000, 4000, 12000, 13000, 27000 |
| `bike-02` | 2000, 15000 |

**Điều cần quan sát:** mỗi kiểu window gom các reading thành nhóm khác nhau, và window phát kết quả vào lúc nào.

## Khái niệm

### Window theo thời gian là khoảng nửa mở

Window theo thời gian là khoảng `[start, end)`: gồm `start`, **không gồm** `end`. Window `[0, 10000)` chứa reading từ 0 tới 9999 ms. Reading đúng 10000 thuộc window sau.

Window **phát kết quả** khi watermark ≥ `end − 1` ([bài 10](10-watermark.md)). Window `[0, 10000)` phát khi watermark tới 9999.

### Năm kiểu window

| Kiểu | Code | Cách cắt |
| --- | --- | --- |
| **Tumbling** | `TumblingEventTimeWindows.of(Duration.ofSeconds(10))` | Các khoảng 10 giây nối tiếp, không chồng nhau. Mỗi record vào đúng 1 window |
| **Sliding** | `SlidingEventTimeWindows.of(Duration.ofSeconds(10), Duration.ofSeconds(5))` | Window dài 10 giây, cứ 5 giây mở một window mới. Các window chồng nhau, mỗi record vào 2 window |
| **Session** | `EventTimeSessionWindows.withGap(Duration.ofSeconds(5))` | Gom các record cách nhau dưới 5 giây thành một phiên. Độ dài window do dữ liệu quyết định |
| **Count** | `countWindow(2)` | Đủ 2 record của key thì phát. Không dùng thời gian |
| **All** | `windowAll(...)` | Window trên stream **chưa** `keyBy`: gom mọi xe chung một window |

Hình dung trên trục thời gian với `bike-01`:

```text
giây         0              5              10             15             20             25             30
bike-01         1        4                       12 13                                        27
tumbling     [-----------0..10------------)[-----------10..20-----------)[-----------20..30-----------)
session 5s      [---------1..9---------)         [-----12..18-----)                           [----27..32---)
count(2)        [1, 4]                           [12, 13]                                     27 chờ mãi
```

Sliding window khó vẽ chung vì các window chồng nhau: với độ dài 10 giây và bước 5 giây, ta có `[-5, 5)`, `[0, 10)`, `[5, 15)`, `[10, 20)`... Mỗi thời điểm nằm trong đúng 2 window.

### Chuỗi gọi

```text
KeyedStream --window(assigner)--> WindowedStream --process/aggregate/reduce--> DataStream
```

`window(...)` chỉ nói **cắt thế nào**. Bước sau nói **tính gì** cho mỗi window, là chủ đề của [bài 13](13-window-function.md). Bài này dùng `process` với `ShowWindow` để in nội dung từng window.

## Đọc code

Mở [WindowAssignerDemo.java](../src/main/java/learn/flink/operators/WindowAssignerDemo.java):

- [Dòng 41–50](../src/main/java/learn/flink/operators/WindowAssignerDemo.java#L41-L50): bảy reading, gán event time bằng `PerRecordWatermarks` với delay 0.
- [Dòng 51](../src/main/java/learn/flink/operators/WindowAssignerDemo.java#L51): `keyBy(deviceId)`.
- [Dòng 53–70](../src/main/java/learn/flink/operators/WindowAssignerDemo.java#L53-L70): `switch` theo `--type`, mỗi nhánh một kiểu window. Nhánh `all` gọi `readings.windowAll(...)` trên stream chưa `keyBy`.
- [Dòng 76–82](../src/main/java/learn/flink/operators/WindowAssignerDemo.java#L76-L82): `ShowWindow` in key, khoảng của window, timestamp các reading trong window, và watermark lúc window phát.

## Chạy và đọc kết quả

### Tumbling

```bash
./run.sh WindowAssignerDemo --type tumbling
```

```text
tumbling> bike-01 [0, 10000) timestamps=[1000, 4000] | phát khi watermark=11999
tumbling> bike-02 [0, 10000) timestamps=[2000] | phát khi watermark=11999
tumbling> bike-01 [10000, 20000) timestamps=[12000, 13000] | phát khi watermark=26999
tumbling> bike-02 [10000, 20000) timestamps=[15000] | phát khi watermark=26999
tumbling> bike-01 [20000, 30000) timestamps=[27000] | phát khi watermark=9223372036854775807
```

- Window `[0, 10000)` của **cả hai xe** phát cùng lúc, khi reading `bike-01 t=12000` đẩy watermark lên 11999. Watermark là của cả stream, không theo từng key, nên reading của xe này làm window của xe khác phát.
- Window `[10000, 20000)` phải chờ tới reading `27000` mới phát, dù dữ liệu thật của nó đã đủ từ lâu.
- Window cuối phát khi dữ liệu hết.

### Sliding

```bash
./run.sh WindowAssignerDemo --type sliding
```

```text
sliding> bike-01 [-5000, 5000) timestamps=[1000, 4000] | phát khi watermark=11999
sliding> bike-02 [-5000, 5000) timestamps=[2000] | phát khi watermark=11999
sliding> bike-01 [0, 10000) timestamps=[1000, 4000] | phát khi watermark=11999
sliding> bike-02 [0, 10000) timestamps=[2000] | phát khi watermark=11999
sliding> bike-01 [5000, 15000) timestamps=[12000, 13000] | phát khi watermark=14999
sliding> bike-02 [10000, 20000) timestamps=[15000] | phát khi watermark=26999
sliding> bike-01 [10000, 20000) timestamps=[12000, 13000] | phát khi watermark=26999
sliding> bike-02 [15000, 25000) timestamps=[15000] | phát khi watermark=26999
sliding> bike-01 [20000, 30000) timestamps=[27000] | phát khi watermark=9223372036854775807
sliding> bike-01 [25000, 35000) timestamps=[27000] | phát khi watermark=9223372036854775807
```

Mỗi reading xuất hiện ở 2 window. Reading `1000` nằm trong `[-5000, 5000)` và `[0, 10000)`. Window bắt đầu từ số âm là bình thường: các window được căn theo bội số của bước trượt 5 giây. Sliding window phù hợp cho câu hỏi kiểu "trung bình 10 giây gần nhất, cập nhật mỗi 5 giây".

### Session

```bash
./run.sh WindowAssignerDemo --type session
```

```text
session> bike-02 [2000, 7000) timestamps=[2000] | phát khi watermark=11999
session> bike-01 [1000, 9000) timestamps=[1000, 4000] | phát khi watermark=11999
session> bike-01 [12000, 18000) timestamps=[12000, 13000] | phát khi watermark=26999
session> bike-02 [15000, 20000) timestamps=[15000] | phát khi watermark=26999
session> bike-01 [27000, 32000) timestamps=[27000] | phát khi watermark=9223372036854775807
```

Session window kéo dài từ reading đầu tới reading cuối **cộng thêm 5 giây**. `1000` và `4000` cách nhau 3 giây, dưới 5 giây, nên chung phiên `[1000, 9000)`, tức 4000 + 5000. Tới `12000` cách 8 giây nên mở phiên mới. Phù hợp cho câu hỏi kiểu "mỗi chuyến đi của xe dài bao lâu".

### Count

```bash
./run.sh WindowAssignerDemo --type count
```

```text
count> bike-01 GlobalWindow timestamps=[1000, 4000] | phát khi watermark=1999
count> bike-01 GlobalWindow timestamps=[12000, 13000] | phát khi watermark=11999
count> bike-02 GlobalWindow timestamps=[2000, 15000] | phát khi watermark=12999
```

Count window không có khoảng thời gian, nên in `GlobalWindow`. Window phát ngay khi đủ 2 reading, không quan tâm watermark. **Reading `bike-01 t=27000` không bao giờ được phát**: nó chờ reading thứ hai không bao giờ tới, kể cả khi dữ liệu đã hết.

### All

```bash
./run.sh WindowAssignerDemo --type all
```

```text
all> mọi xe [0, 10000) readings=[bike-01@1000, bike-02@2000, bike-01@4000]
all> mọi xe [10000, 20000) readings=[bike-01@12000, bike-01@13000, bike-02@15000]
all> mọi xe [20000, 30000) readings=[bike-01@27000]
```

`windowAll` gom mọi xe vào chung window. Vì không có key để chia, bước này **luôn chạy 1 subtask**, dù job đặt parallelism bao nhiêu.

## Lỗi hay gặp

- **Quên gán event time** trước window event time: lỗi `Record has Long.MIN_VALUE timestamp` ([bài 10](10-watermark.md#lỗi-hay-gặp)).
- **Window không bao giờ phát** vì watermark không tăng: không có record mới, hoặc một nguồn im lặng giữ watermark ([bài 10](10-watermark.md#lỗi-hay-gặp)).
- **Count window giữ dữ liệu mãi** khi không đủ số record. Cần phát theo cả thời gian lẫn số lượng thì phải tự viết trigger.
- **`windowAll` làm nghẽn job** vì chỉ chạy 1 subtask. Nếu được, `keyBy` trước rồi dùng `window`.

## Thử thêm

Chạy cả năm `--type` và trả lời: reading `bike-02 t=15000` thuộc bao nhiêu window ở mỗi kiểu?

<details>
<summary>Đáp án</summary>

- `tumbling`: 1 window, `[10000, 20000)`.
- `sliding`: 2 window, `[10000, 20000)` và `[15000, 25000)`.
- `session`: 1 phiên, `[15000, 20000)`.
- `count`: 1 window, chung với reading `2000`, cũng của `bike-02`.
- `all`: 1 window, `[10000, 20000)`, chung với hai reading của `bike-01`.

</details>

## Tài liệu

- [Windows: Window Assigners](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/#window-assigners)

[Mục lục](../README.md) · [← 11. Timer](11-timer.md) · [13. Window function →](13-window-function.md)
