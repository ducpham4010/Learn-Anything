# 12 · Window, aggregate và late data

Bài này tính tốc độ trung bình theo từng xe và từng cửa sổ 10 giây. Bạn sẽ nhìn cùng một reading đến muộn đi sang side output ở lần chạy thứ nhất và làm window phát bản cập nhật ở lần chạy thứ hai. [Mã EventTimeJob](../_shared/src/main/java/learn/flink/advanced/EventTimeJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Xác định window của một event theo timestamp và biên `[start, end)`.
- Phân biệt watermark delay với allowed lateness, và đo tác động của từng tham số.
- Đọc kết quả phát lại của window và event bị đẩy ra side output.

## Từ event timestamp đến một hàng aggregate

`keyBy(reading -> reading.f0)` chọn xe. Tumbling window chia event time thành các khoảng liền kề như `[0,10000)` và `[10000,20000)`. Event 10.000 thuộc cửa sổ thứ hai vì biên trên loại trừ. Với mỗi cặp **key và window**, `SpeedTotals` cộng dồn số reading và tổng tốc độ. `FormatWindow` lấy `sum / count` và gắn key, start, end vào record kết quả.

| Giai đoạn | Áp dụng cho cửa sổ `[0,10000)` |
| --- | --- |
| Thu thập | Reading 1.000 tốc độ 10 và 4.000 tốc độ 20 tạo accumulator `(2,30)` |
| Trigger đầu tiên | Watermark 10.499 đã qua timestamp cuối của window là 9.999, Flink phát trung bình 15 |
| Allowed lateness | Giữ state thêm tối đa 5.000 ms event time ở lượt thứ hai. Reading 7.000 vẫn cập nhật accumulator thành `(3,60)` |
| Cleanup | Với lateness 5.000, watermark 15.999 đã vượt mốc dọn state 14.999. Reading 8.000 đi vào `too-late` |

```mermaid
flowchart TD
    R["Reading đến"] --> W["Xác định key và window"]
    W --> D{"Watermark đã tới mốc cleanup?"}
    D -->|Rồi| L["Side output too-late"]
    D -->|Chưa| A["Cập nhật count và sum"]
    A --> T{"Window đã tới mốc phát?"}
    T -->|Rồi| O["Phát aggregate hiện tại"]
    T -->|Chưa| N["Chờ event-time trigger"]
```

**Watermark delay** quyết định tốc độ tiến của watermark. **Allowed lateness** quyết định giữ state cửa sổ bao lâu sau mốc phát đầu để nhận reading muộn. Lab giữ delay 2.000 ms ở cả hai lần để đo riêng tác động của allowed lateness. [Windows và late data](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/) · [Bài 11 · Watermark](../11-watermarks/README.md)

## Job này trên runtime

```text
Source: Fixed event order -> Emit watermark on each record  --HASH-->  Average speed per 10 s window -> (Sink: Print windows, Sink: Print too-late)
```

Window operator là keyed operator, nên đứng sau edge `HASH`. Hai print sink, một cho kết quả window và một cho side output `too-late`, đều chain vào window operator. Accumulator `(count, sum)` của mỗi cặp key và window nằm trong keyed state của subtask giữ key đó, cho tới khi watermark vượt mốc cleanup.

## Thực hành

```bash
cd flink-advanced/12-windows
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký rồi chạy hai job lần lượt, đợi `FINISHED` giữa hai lần.

```bash
bash ../_shared/flink-job.sh run EventTimeJob 1 --demo windows --lateness-ms 0
bash ../_shared/flink-job.sh run EventTimeJob 1 --demo windows --lateness-ms 5000
docker compose logs taskmanager | grep -E 'window>|too-late>'
```

| Quan sát trong window `[0,10000)` | Allowed lateness 0 | Allowed lateness 5.000 ms |
| --- | --- | --- |
| Event 12.500 đến và watermark thành 10.499 | Kết quả đầu `count=2 sum=30 avg=15.0` | Cùng kết quả đầu |
| Event 7.000 đến sau lần phát đầu | Side output `too-late` | Phát lại `count=3 sum=60 avg=20.0` |
| Event 8.000 đến sau watermark 15.999 | Side output `too-late` | Side output `too-late` vì state window đã được dọn |

Nguồn mẫu bounded phát watermark cuối khi kết thúc nên window thứ hai cũng xuất hiện. Thử dedup hoặc upsert kết quả trong sink theo `(deviceId, windowStart)` khi hệ thống cần một hàng kết quả cho mỗi cửa sổ và cho phép cập nhật muộn.

## Kiểm tra kết quả do window phát lại

Chỉ lọc window có `start=0 end=10000` khi so hai lần. Ở cấu hình 5.000 ms, hai dòng kết quả cho cùng key và window là hai phiên bản của cùng một aggregate. Nếu hệ thống downstream muốn một hàng kết quả cuối, có thể dùng sink hỗ trợ cập nhật theo `(deviceId, windowStart)`.

**Không thấy output trong một luồng live?** Kiểm tra `currentInputWatermark` có qua 9.999 chưa. Một nguồn đang chạy nhưng không gửi record mới có thể chưa đẩy watermark tới mốc trigger. Nguồn hữu hạn trong lab có watermark cuối, nên kết quả của window cuối vẫn xuất hiện khi nguồn kết thúc.

## Kết thúc lab

```bash
docker compose down
```
