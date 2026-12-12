# 14. Late data: record tới sau khi window đã đóng

[Mục lục](../README.md) · [← 13. Window function](13-window-function.md) · [15. union →](15-union.md)

> **Demo:** [LateDataDemo.java](../src/main/java/learn/flink/operators/LateDataDemo.java) · **Chạy:** `./run.sh LateDataDemo` · **Thời gian:** 25 phút

## Bài toán

Window `[0, 10000)` đã phát kết quả "trung bình 15". Vài giây sau, một reading `t=7000` mới tới vì mạng chậm. Có ba lựa chọn:

1. Bỏ reading đó. Đây là mặc định của Flink, và nó **không báo gì**.
2. Tính lại window và phát kết quả mới.
3. Gửi reading đó sang một nhánh riêng để xử lý hoặc ghi log.

Đầu vào, theo thứ tự tới. Watermark dùng delay 0, nên sau mỗi record watermark bằng timestamp lớn nhất − 1:

| # | Reading | Watermark sau record này | Ghi chú |
| --- | --- | --- | --- |
| 1 | t=1000 | 999 | |
| 2 | t=4000 | 3999 | |
| 3 | t=12000 | 11999 | Window `[0, 10000)` phát |
| 4 | t=7000 | 11999 | **Trễ**: thuộc window `[0, 10000)` đã phát |
| 5 | t=18000 | 17999 | |
| 6 | t=8000 | 17999 | **Trễ hơn nữa** |
| 7 | t=25000 | 24999 | Window `[10000, 20000)` phát |

**Điều cần quan sát:** hai record trễ `7000` và `8000` đi đâu khi đổi `allowedLateness`.

## Khái niệm

| Cấu hình | Tác dụng |
| --- | --- |
| `allowedLateness(Duration)` | Giữ window thêm một khoảng **sau khi đã phát**. Record trễ tới trong khoảng này được thêm vào window và window **phát lại** kết quả mới |
| `sideOutputLateData(tag)` | Record trễ **quá** khoảng cho phép được gửi vào side output `tag`, thay vì bị bỏ |

Mốc thời gian của window `[0, 10000)` với `allowedLateness = L`:

| Watermark | Trạng thái window | Record của window này tới lúc đó |
| --- | --- | --- |
| < 9999 | Đang mở | Được thêm vào bình thường |
| ≥ 9999 | **Phát kết quả lần đầu** | |
| 9999 tới < 9999 + L | Đã phát nhưng còn giữ | Được thêm vào và window **phát lại** |
| ≥ 9999 + L | **Bị xóa** khỏi state | Đi vào side output; không có side output thì bị bỏ |

Với L = 0, mặc định, window bị xóa ngay khi phát. Mọi record trễ đều quá giới hạn.

```mermaid
flowchart LR
    R["Record của window [0, 10000)"] --> Q{"Watermark lúc record tới"}
    Q -->|"nhỏ hơn 9999"| A["Thêm vào window đang mở"]
    Q -->|"từ 9999 tới 9999 + L"| B["Thêm vào window, phát lại kết quả"]
    Q -->|"từ 9999 + L trở lên"| C["sideOutputLateData hoặc bị bỏ"]
```

## Đọc code

Mở [LateDataDemo.java](../src/main/java/learn/flink/operators/LateDataDemo.java):

- [Dòng 21](../src/main/java/learn/flink/operators/LateDataDemo.java#L21): tag `TOO_LATE` cho side output, có `{}` như [bài 05](05-process-function.md#đọc-code).
- [Dòng 28–37](../src/main/java/learn/flink/operators/LateDataDemo.java#L28-L37): bảy reading và watermark delay 0.
- [Dòng 39](../src/main/java/learn/flink/operators/LateDataDemo.java#L39): window tumbling 10 giây.
- [Dòng 40](../src/main/java/learn/flink/operators/LateDataDemo.java#L40): `allowedLateness(Duration.ofMillis(latenessMs))`, lấy từ tham số `--lateness-ms`, mặc định 0.
- [Dòng 41](../src/main/java/learn/flink/operators/LateDataDemo.java#L41): `sideOutputLateData(TOO_LATE)`.
- [Dòng 42](../src/main/java/learn/flink/operators/LateDataDemo.java#L42): dùng lại `ShowWindow` của [bài 12](12-window-assigner.md) để in nội dung window.
- [Dòng 44–45](../src/main/java/learn/flink/operators/LateDataDemo.java#L44-L45): in window và in side output.

## Chạy và đọc kết quả

### allowedLateness = 0

```bash
./run.sh LateDataDemo
```

```text
window> bike-01 [0, 10000) timestamps=[1000, 4000] | phát khi watermark=11999
too-late> bike-01 t=7000 speed=30
too-late> bike-01 t=8000 speed=99
window> bike-01 [10000, 20000) timestamps=[12000, 18000] | phát khi watermark=24999
window> bike-01 [20000, 30000) timestamps=[25000] | phát khi watermark=9223372036854775807
```

Window `[0, 10000)` phát với 2 reading rồi bị xóa ngay. Cả `7000` và `8000` đi vào `too-late`. Nếu không có `sideOutputLateData`, hai dòng `too-late` biến mất và **không có lỗi hay log nào**. Dấu vết duy nhất là metric `numLateRecordsDropped` của operator.

### allowedLateness = 5000

```bash
./run.sh LateDataDemo --lateness-ms 5000
```

```text
window> bike-01 [0, 10000) timestamps=[1000, 4000] | phát khi watermark=11999
window> bike-01 [0, 10000) timestamps=[1000, 4000, 7000] | phát khi watermark=11999
too-late> bike-01 t=8000 speed=99
window> bike-01 [10000, 20000) timestamps=[12000, 18000] | phát khi watermark=24999
window> bike-01 [20000, 30000) timestamps=[25000] | phát khi watermark=9223372036854775807
```

Window `[0, 10000)` được giữ tới khi watermark ≥ 14999.

- `7000` tới khi watermark là 11999 < 14999: được thêm vào, window **phát lại** với 3 reading.
- `18000` đẩy watermark lên 17999 ≥ 14999: window bị xóa.
- `8000` tới sau đó nên vào `too-late`.

### allowedLateness = 10000

```bash
./run.sh LateDataDemo --lateness-ms 10000
```

```text
window> bike-01 [0, 10000) timestamps=[1000, 4000] | phát khi watermark=11999
window> bike-01 [0, 10000) timestamps=[1000, 4000, 7000] | phát khi watermark=11999
window> bike-01 [0, 10000) timestamps=[1000, 4000, 7000, 8000] | phát khi watermark=17999
window> bike-01 [10000, 20000) timestamps=[12000, 18000] | phát khi watermark=24999
window> bike-01 [20000, 30000) timestamps=[25000] | phát khi watermark=9223372036854775807
```

Window được giữ tới watermark 19999. Cả hai record trễ đều được thêm vào, window `[0, 10000)` phát **ba lần**. Không còn dòng `too-late`.

## Đánh đổi

| `allowedLateness` lớn | `allowedLateness` nhỏ |
| --- | --- |
| Ít record bị mất | Nhiều record vào side output hoặc bị bỏ |
| Window giữ state lâu hơn, tốn bộ nhớ | State được dọn sớm |
| Một window phát nhiều kết quả | Mỗi window phát một lần |

Khi một window có thể phát nhiều lần, **nơi nhận phải ghi đè** kết quả theo `(key, window start)`, không cộng dồn. Nếu không, số liệu bị đếm trùng.

Phân biệt hai loại "chờ":

- **Delay của watermark** ([bài 10](10-watermark.md)) làm chậm lần phát **đầu tiên** để chờ dữ liệu sai thứ tự.
- **`allowedLateness`** giữ window **sau** lần phát đầu để sửa kết quả.

## Trong code thật

[TelemetryJob dòng 77](../../src/main/java/learn/flink/TelemetryJob.java#L77) dùng `sideOutputLateData(LATE_READINGS)` với lateness mặc định 0, rồi ghi record trễ ra Kafka dưới dạng `bike-01,late,...` để có thể kiểm tra sau.

## Thử thêm

Chạy với `--lateness-ms 5000` và `--lateness-ms 10000`, đối chiếu với bảng mốc thời gian. Với `--lateness-ms 6000`, record `8000` vào window hay vào `too-late`?

<details>
<summary>Đáp án</summary>

Vào `too-late`. Window bị xóa khi watermark ≥ 9999 + 6000 = 15999. Record `18000` đẩy watermark lên 17999 trước khi `8000` tới, nên window đã bị xóa. Để `8000` được nhận, lateness phải đủ lớn để 9999 + L > 17999, tức là L ≥ 8001.

</details>

## Tài liệu

- [Windows: Allowed Lateness](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/#allowed-lateness)

[Mục lục](../README.md) · [← 13. Window function](13-window-function.md) · [15. union →](15-union.md)
