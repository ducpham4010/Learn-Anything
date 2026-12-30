# 12 · Window, aggregate và late data

Bài này tính tốc độ trung bình theo từng xe và từng cửa sổ 10 giây. Bạn sẽ nhìn cùng một reading đến muộn đi sang side output ở lần chạy thứ nhất, rồi làm window phát bản cập nhật ở lần chạy thứ hai. [Mã event_time.py](../_shared/jobs/event_time.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Xác định window của một event theo timestamp và biên `[start, end)`.
- Phân biệt watermark delay với allowed lateness, và đo tác động của từng tham số.
- Đọc kết quả phát lại của window và event bị đẩy ra side output.

**Nên làm trước:** [Bài 11 · Watermark](../11-watermarks/README.md).

## Từ event timestamp đến một hàng aggregate

```python
too_late = OutputTag("too-late", reading_type())
windows = (keyed.window(TumblingEventTimeWindows.of(Time.seconds(10)))
           .allowed_lateness(args.lateness_ms)
           .side_output_late_data(too_late)
           .aggregate(SpeedTotals(), FormatWindow(),
                      accumulator_type=Types.TUPLE([Types.LONG(), Types.LONG()]),
                      output_type=Types.STRING()))
windows.get_side_output(too_late).print("too-late")
```

Tumbling window chia event time thành các khoảng liền kề như `[0,10000)` và `[10000,20000)`. Event 10.000 thuộc cửa sổ thứ hai vì biên trên loại trừ. Với mỗi cặp **key và window**, `SpeedTotals` cộng dồn `(số reading, tổng tốc độ)`. `FormatWindow` tính trung bình và gắn key, start, end vào kết quả. Accumulator nằm trong state của Flink nên phải khai báo `accumulator_type`.

| Giai đoạn | Áp dụng cho cửa sổ `[0,10000)` |
| --- | --- |
| Thu thập | Reading 1.000 tốc độ 10 và 4.000 tốc độ 20 tạo accumulator `(2,30)` |
| Trigger đầu tiên | Watermark 10.499 đã qua timestamp cuối của window là 9.999, Flink phát trung bình 15 |
| Allowed lateness | Ở lượt thứ hai, state được giữ thêm 5.000 ms event time. Reading 7.000 cập nhật accumulator thành `(3,60)` |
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

**Watermark delay** quyết định watermark đi sau event mới nhất bao xa. **Allowed lateness** quyết định giữ state của cửa sổ bao lâu sau lần phát đầu. Lab giữ delay 2.000 ms ở cả hai lần để đo riêng tác động của allowed lateness. [Windows](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/operators/windows/)

## Job này trên runtime

Vertex thứ nhất giống hệt bài 11. Vertex thứ hai, sau edge `HASH`:

```text
Average speed per 10 s window -> (Sink: Print windows, Map -> Sink: Print too-late)
```

Hai print sink, một cho kết quả window và một cho side output, đều chain vào window operator. Accumulator của mỗi cặp key và window nằm trong keyed state cho tới khi watermark vượt mốc cleanup.

**Một bẫy của PyFlink.** Trong code, `reading_type()` là hàm tạo `TypeInformation` **mới** mỗi lần gọi, thay vì một hằng số dùng chung. `OutputTag` được đóng gói gửi kèm hàm Python. Một `TypeInformation` đã dùng khi dựng đồ thị thì đang giữ đối tượng Java và không đóng gói được nữa. Dùng chung hằng số sẽ gây `TypeError: cannot pickle '_thread.RLock' object` lúc submit.

## Thực hành

```bash
cd flink-advanced-python/12-windows
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký rồi chạy hai job lần lượt, đợi `FINISHED` giữa hai lần.

```bash
bash ../_shared/flink-job.sh run event_time 1 --demo windows --lateness-ms 0
bash ../_shared/flink-job.sh run event_time 1 --demo windows --lateness-ms 5000
docker compose logs taskmanager | grep -E 'window>|too-late>'
```

| Quan sát trong window `[0,10000)` | Allowed lateness 0 | Allowed lateness 5.000 ms |
| --- | --- | --- |
| Event 12.500 đến và watermark thành 10.499 | `count=2 sum=30 avg=15.0` | Cùng kết quả đầu |
| Event 7.000 đến sau lần phát đầu | Side output `too-late` | Phát lại `count=3 sum=60 avg=20.0` |
| Event 8.000 đến sau watermark 15.999 | Side output `too-late` | Side output `too-late` vì state window đã được dọn |

Ở cả hai lần còn có window thứ hai: `start=10000 end=20000 count=2 sum=90 avg=45.0`. Nguồn hữu hạn phát watermark cuối khi kết thúc, nên window cuối vẫn được đóng.

## Kiểm tra kết quả do window phát lại

Ở cấu hình 5.000 ms, hai dòng của cùng key và `start=0` là hai phiên bản của cùng một aggregate, không phải hai kết quả để cộng lại. Nếu downstream cần một hàng cuối cùng cho mỗi cửa sổ, dùng sink hỗ trợ upsert theo `(device, window start)`.

**Không thấy output trong một luồng live?** Kiểm tra watermark hiện tại của window operator trong UI (tab **Watermarks** của vertex) đã qua 9.999 chưa. Nguồn đang chạy nhưng không có record mới có thể chưa đẩy watermark tới mốc trigger.

**Tự kiểm tra.** Dự đoán bằng bảng của bài 11, rồi chạy lần thứ ba với `--out-of-order-ms 6000 --lateness-ms 0`. Khi reading 7.000 đến, watermark mới ở 6.499 nên window đầu chưa phát, và 7.000 được tính vào lần phát đầu tiên: `count=3 sum=60 avg=20.0`. Reading 8.000 vẫn vào `too-late` vì watermark lúc đó là 11.999.

## Kết thúc lab

```bash
docker compose down
```
