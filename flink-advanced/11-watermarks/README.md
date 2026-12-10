# 11 · Event time và watermark

Thiết bị có thể ghi reading ở giây thứ 7 nhưng gửi sau reading của giây thứ 12,5. Bài này cho cùng một chuỗi đến sai thứ tự chạy với hai độ trễ watermark để thấy downstream xem thời gian sự kiện đã tiến tới đâu. [Mã EventTimeJob](../_shared/src/main/java/learn/flink/advanced/EventTimeJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Phân biệt event time, thứ tự đến và processing time.
- Tính watermark từ timestamp lớn nhất và độ trễ cho phép.
- Giải thích vì sao watermark không lùi và operator nhiều input lấy watermark nhỏ nhất.

## Ba mốc thời gian cần phân biệt

| Mốc | Trong lab |
| --- | --- |
| Event time | Timestamp của reading, lấy từ `reading.f1` |
| Thứ tự đến | Thứ tự `1000, 4000, 12500, 7000, 18000, 8000` được source phát |
| Processing time | Đồng hồ của runtime khi xử lý. Replay dữ liệu cũ vẫn giữ nguyên event time |

`assignTimestampsAndWatermarks` gán timestamp vào record và chạy generator. Generator trong bài lưu timestamp lớn nhất, rồi phát `maxTimestamp - delayMs - 1` ngay sau mỗi record. Ví dụ ngay sau event 12.500 ms, watermark thành 10.499 hoặc 6.499 tùy cấu hình. Record đến kế tiếp là 7.000 ms, nên probe ở downstream ghi lại hai mốc đó. Record 7.000 không làm giảm `maxTimestamp`.

```mermaid
sequenceDiagram
    participant S as Source
    participant G as Timestamp và watermark
    participant P as Watermark probe
    S->>G: Reading 12.500
    G->>P: Phát reading 12.500
    G->>P: Phát watermark 10.499
    S->>G: Reading 7.000
    G->>P: Phát reading 7.000
    Note over P: Probe in watermarkBefore 10.499
```

### Khi có nhiều input

Watermark downstream đi theo mốc nhỏ nhất của các kênh đang hoạt động. Nếu hai kênh lần lượt ở 10.499 và 6.499, downstream mới tiến tới 6.499. Khi kênh thứ hai được đánh dấu idle, nó tạm thời không giữ watermark lại. Lab chạy parallelism 1 để cô lập tác động của `delayMs`. Trong luồng live, chiến lược có thể phát theo chu kỳ và cấu hình idleness cho nguồn bị im lặng. [Generating Watermarks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/)

## Job này trên runtime

```text
Source: Fixed event order -> Emit watermark on each record  --HASH-->  Watermark probe -> Sink: Print to Std. Out
```

Bộ sinh watermark chạy trong cùng chain với source. Watermark là một phần tử đặc biệt đi chung luồng với record qua edge `HASH`. Mỗi subtask upstream gửi watermark tới **mọi** subtask downstream, và subtask downstream lấy watermark nhỏ nhất trong các input. Lab chạy p=1 nên chỉ có một kênh: probe nhận đúng watermark do generator phát.

## Thực hành

```bash
cd flink-advanced/11-watermarks
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký. Chạy từng job với parallelism 1 để giữ thứ tự mẫu. Đợi job `FINISHED` trước khi chạy lệnh tiếp theo.

```bash
bash ../_shared/flink-job.sh run EventTimeJob 1 --demo watermarks --out-of-order-ms 2000
bash ../_shared/flink-job.sh run EventTimeJob 1 --demo watermarks --out-of-order-ms 6000
docker compose logs taskmanager | grep 'watermark>'
```

| Event đến | Watermark trước event với delay 2.000 ms | Với delay 6.000 ms |
| --- | ---: | ---: |
| 4.000 | -1.001 | -5.001 |
| 7.000 | 10.499 | 6.499 |
| 8.000 | 15.999 | 11.999 |

Khi delay là 6.000 ms, timestamp 7.000 vẫn lớn hơn watermark 6.499 tại thời điểm event đó tới. So sánh này giúp diễn giải thời điểm window đóng ở bài kế tiếp. Watermark downstream với nhiều kênh chịu ảnh hưởng của kênh đang hoạt động chậm nhất. Với nguồn live, thử dùng `forBoundedOutOfOrderness(...).withIdleness(...)` để xử lý partition im lặng và xem tác động tới độ trễ.

## Tự kiểm tra bằng hai record

- **Reading 7.000 vượt qua watermark nào?** Với delay 2.000, watermark đã ở 10.499. Với delay 6.000, watermark mới ở 6.499. Bài window sẽ dùng mốc này để giải thích lúc nào cửa sổ phát kết quả.
- **Reading 8.000 có làm watermark lùi?** Không. Sau 18.000, max vẫn là 18.000 nên watermark lần lượt giữ 15.999 hoặc 11.999.
- **Vì sao reading đầu có thể in `-9223372036854775808`?** Đó là `Long.MIN_VALUE` trước watermark đầu tiên. Probe đọc watermark đã nhận **trước** khi generator phát watermark do reading hiện tại tạo ra. [Bài 12 · Window](../12-windows/README.md)

## Kết thúc lab

```bash
docker compose down
```
