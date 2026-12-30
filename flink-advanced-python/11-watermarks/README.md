# 11 · Event time và watermark

Thiết bị có thể ghi reading ở giây thứ 7 nhưng gửi sau reading của giây thứ 12,5. Bài này cho cùng một chuỗi đến sai thứ tự chạy với hai độ trễ watermark để thấy downstream xem thời gian sự kiện đã tiến tới đâu. [Mã event_time.py](../_shared/jobs/event_time.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Phân biệt event time, thứ tự đến và processing time.
- Tính watermark từ timestamp lớn nhất và độ trễ cho phép.
- Giải thích vì sao watermark không lùi, và vì sao watermark định kỳ có thể đến sau record kế tiếp.

## Ba mốc thời gian cần phân biệt

| Mốc | Trong lab |
| --- | --- |
| Event time | Timestamp của reading, lấy từ `reading[1]` |
| Thứ tự đến | Thứ tự `1000, 4000, 12500, 7000, 18000, 8000` được phát, mỗi event cách nhau 0,5 giây |
| Processing time | Đồng hồ của runtime khi xử lý. Replay dữ liệu cũ vẫn giữ nguyên event time |

```python
env.get_config().set_auto_watermark_interval(100)

strategy = (WatermarkStrategy
            .for_bounded_out_of_orderness(Duration.of_millis(args.out_of_order_ms))
            .with_timestamp_assigner(EventTimestamp()))
```

`EventTimestamp.extract_timestamp` là hàm Python trả về event time. Bộ sinh watermark nằm trong JVM: nó nhớ timestamp lớn nhất đã thấy và **cứ 100 ms một lần** phát `maxTimestamp - delay - 1`. Sau event 12.500 ms, watermark thành 10.499 hoặc 6.499 tùy cấu hình. Event kế tiếp là 7.000 ms, và nó không làm giảm `maxTimestamp`.

```mermaid
sequenceDiagram
    participant S as Slow arrival
    participant G as Timestamps/Watermarks
    participant P as Watermark probe
    S->>G: Reading 12.500
    G->>P: Reading 12.500
    Note over G: Tối đa 100 ms sau
    G->>P: Watermark 10.499
    Note over S: Ngủ 0,5 giây
    S->>G: Reading 7.000
    G->>P: Reading 7.000
    Note over P: Probe in watermarkBefore=10499
```

**Vì sao phải ngủ 0,5 giây giữa hai event?** Watermark được phát định kỳ, không theo từng record. Nếu sáu event đến trong vài mili giây, probe sẽ thấy watermark ban đầu cho cả sáu. Bản Java tự viết bộ sinh watermark theo từng record. PyFlink chỉ có sẵn các chiến lược định kỳ, nên lab làm chậm nguồn. Đây cũng là hành vi thật của phần lớn job production.

### Khi có nhiều input

Watermark downstream đi theo mốc **nhỏ nhất** của các kênh đang hoạt động. Nếu hai kênh ở 10.499 và 6.499, downstream mới tiến tới 6.499. Một kênh im lặng vì vậy có thể giữ watermark của cả job. `with_idleness(...)` cho phép bỏ qua kênh đó tạm thời. Lab chạy parallelism 1 để cô lập tác động của `--out-of-order-ms`. [Generating Watermarks](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/event-time/generating_watermarks/)

## Job này trên runtime

```text
Source: Event order -> Slow arrival, Extract-Timestamp -> Timestamps/Watermarks -> Remove-Timestamp -> _stream_key_by_map_operator  --HASH-->  Watermark probe -> Sink: Print to Std. Out
```

Một dòng `assign_timestamps_and_watermarks` tạo ba operator: `Extract-Timestamp` gọi hàm Python, `Timestamps/Watermarks` chạy trong JVM, và `Remove-Timestamp` bỏ cột tạm. Watermark đi chung luồng với record qua edge `HASH`. Mỗi subtask upstream gửi watermark tới **mọi** subtask downstream.

## Thực hành

```bash
cd flink-advanced-python/11-watermarks
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký. Chạy từng job với parallelism 1 để giữ thứ tự mẫu. Đợi job `FINISHED` trước khi chạy lệnh tiếp theo.

```bash
bash ../_shared/flink-job.sh run event_time 1 --demo watermarks --out-of-order-ms 2000
bash ../_shared/flink-job.sh run event_time 1 --demo watermarks --out-of-order-ms 6000
docker compose logs taskmanager | grep 'watermark>'
```

Kết quả đo được, theo thứ tự đến:

| Event đến | `watermarkBefore`, delay 2.000 ms | `watermarkBefore`, delay 6.000 ms |
| ---: | ---: | ---: |
| 1.000 | -9223372036854775808 | -9223372036854775808 |
| 4.000 | -1.001 | -5.001 |
| 12.500 | 1.999 | -2.001 |
| 7.000 | 10.499 | 6.499 |
| 18.000 | 10.499 | 6.499 |
| 8.000 | 15.999 | 11.999 |

Khi delay là 6.000 ms, timestamp 7.000 vẫn lớn hơn watermark 6.499 lúc event đó tới, nên nó chưa "muộn". Với delay 2.000 ms, watermark đã ở 10.499, nên event 7.000 đến muộn. Bài kế tiếp dùng mốc này để giải thích lúc window đóng.

## Tự kiểm tra

- **Reading 8.000 có làm watermark lùi?** Không. Sau 18.000, max vẫn là 18.000 nên watermark giữ 15.999 hoặc 11.999.
- **Vì sao reading đầu in `-9223372036854775808`?** Đó là giá trị nhỏ nhất của kiểu `long`, tức chưa có watermark nào.
- **Đặt `set_auto_watermark_interval(1000)` thì sao?** Watermark phát mỗi giây trong khi event đến mỗi 0,5 giây, nên một số dòng in watermark cũ hơn bảng trên. Trong lần thử với delay 2.000 ms, event 7.000 thấy watermark 1.999 thay vì 10.499, nên không còn bị coi là muộn. Khoảng phát watermark vì vậy cũng ảnh hưởng tới kết quả window.
- **Tăng delay có hại gì không?** Kết quả window đến muộn hơn, và state phải giữ lâu hơn. [Bài 12 · Window](../12-windows/README.md)

## Kết thúc lab

```bash
docker compose down
```
