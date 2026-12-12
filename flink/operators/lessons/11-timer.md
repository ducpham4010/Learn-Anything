# 11. Timer: làm việc khi thời gian tới

[Mục lục](../README.md) · [← 10. Watermark](10-watermark.md) · [12. Window assigner →](12-window-assigner.md)

> **Demo:** [TimerDemo.java](../src/main/java/learn/flink/operators/TimerDemo.java) · **Chạy:** `./run.sh TimerDemo` · **Thời gian:** 30 phút

## Bài toán

Ta muốn cảnh báo khi một xe **im lặng**: không gửi reading nào trong 5 giây event time. Khó ở chỗ: khi xe im lặng thì không có record nào của xe đó tới. Code chạy theo record không có cơ hội chạy. Ta cần một cách để Flink **tự gọi lại** khi tới mốc thời gian.

Đầu vào:

| Reading | Ghi chú |
| --- | --- |
| `bike-01 t=1000` | |
| `bike-01 t=2000` | bike-01 vẫn hoạt động |
| `bike-02 t=3000` | Reading duy nhất của bike-02 |
| `bike-01 t=9000` | bike-01 im lặng 7 giây trước reading này, nhưng vẫn quay lại |

**Điều cần quan sát:** cảnh báo của `bike-02` được phát khi một reading của `bike-01` tới; timer đã hủy thì không chạy.

## Khái niệm

### Timer là gì

Trong `KeyedProcessFunction`, bạn có thể **hẹn** Flink gọi method `onTimer` của bạn vào một thời điểm:

| Method | Làm gì |
| --- | --- |
| `ctx.timerService().registerEventTimeTimer(t)` | Hẹn gọi `onTimer` khi **watermark** ≥ `t` |
| `ctx.timerService().deleteEventTimeTimer(t)` | Hủy hẹn đã đặt tại `t` |
| `ctx.timerService().registerProcessingTimeTimer(t)` | Hẹn theo **giờ máy** thay vì watermark |
| `onTimer(long timestamp, OnTimerContext ctx, Collector out)` | Method Flink gọi khi tới hẹn |

Đặc điểm của timer:

- **Thuộc về key.** Timer đặt khi xử lý record của `bike-02` sẽ chạy với key `bike-02`. Trong `onTimer`, `ctx.getCurrentKey()` trả về `bike-02`, và state đọc được là state của `bike-02`.
- **Event-time timer chạy theo watermark**, không theo giờ máy. Watermark là của cả stream, nên record của xe này có thể đẩy watermark lên và làm timer của xe khác chạy.
- **Được lưu vào checkpoint** như state. Job restart, timer vẫn còn.
- **Không trùng lặp.** Đăng ký hai lần cùng key, cùng thời điểm thì chỉ chạy một lần.

### Mẫu "hủy timer cũ, đặt timer mới"

Mỗi lần xe gửi reading, nó "chưa im lặng". Vì vậy:

1. Hủy timer đang chờ của xe, nếu có.
2. Đặt timer mới tại `timestamp + 5000`.
3. Lưu mốc timer mới vào `ValueState`, để lần sau biết mà hủy.

Nếu không có reading nào tới trong 5 giây, timer không bị hủy và `onTimer` chạy, phát cảnh báo.

## Đọc code

Mở [TimerDemo.java](../src/main/java/learn/flink/operators/TimerDemo.java):

- [Dòng 31–32](../src/main/java/learn/flink/operators/TimerDemo.java#L31-L32): gán event time và watermark bằng `PerRecordWatermarks` với delay 0 ([bài 10](10-watermark.md#vì-sao-demo-dùng-perrecordwatermarks)).
- [Dòng 33–34](../src/main/java/learn/flink/operators/TimerDemo.java#L33-L34): `keyBy(deviceId)` rồi `process(new InactivityAlert())`. Timer chỉ dùng được sau `keyBy`.
- [Dòng 42–43](../src/main/java/learn/flink/operators/TimerDemo.java#L42-L43): `TIMEOUT_MS = 5000` và state `pendingTimer` lưu mốc timer đang chờ.
- [Dòng 51–64](../src/main/java/learn/flink/operators/TimerDemo.java#L51-L64): `processElement`:
  - Có timer cũ thì `deleteEventTimeTimer(previous)` ([dòng 54](../src/main/java/learn/flink/operators/TimerDemo.java#L54)).
  - Đặt timer mới tại `reading.timestamp + TIMEOUT_MS` ([dòng 57](../src/main/java/learn/flink/operators/TimerDemo.java#L57)) và lưu vào state.
  - In ra watermark hiện tại, timer bị hủy và timer mới.
- [Dòng 67–71](../src/main/java/learn/flink/operators/TimerDemo.java#L67-L71): `onTimer` phát cảnh báo và `clear()` state.

## Chạy và đọc kết quả

```bash
./run.sh TimerDemo
```

```text
timer> bike-01 t=1000 watermark=-9223372036854775808 | đặt timer 6000
timer> bike-01 t=2000 watermark=999 | hủy timer 6000 | đặt timer 7000
timer> bike-02 t=3000 watermark=1999 | đặt timer 8000
timer> bike-01 t=9000 watermark=2999 | hủy timer 7000 | đặt timer 14000
timer> bike-02 onTimer(8000) vì watermark=8999 → im lặng 5 s
timer> bike-01 onTimer(14000) vì watermark=9223372036854775807 → im lặng 5 s
```

Lần theo từng bước. Delay là 0, nên sau mỗi record, watermark = timestamp lớn nhất − 1:

| Bước | Sự kiện | Timer đang chờ sau bước này | Watermark sau bước này |
| --- | --- | --- | --- |
| 1 | `bike-01 t=1000`: đặt timer 6000 | bike-01: 6000 | 999 |
| 2 | `bike-01 t=2000`: hủy 6000, đặt 7000 | bike-01: 7000 | 1999 |
| 3 | `bike-02 t=3000`: đặt 8000 | bike-01: 7000, bike-02: 8000 | 2999 |
| 4 | `bike-01 t=9000`: hủy 7000, đặt 14000 | bike-01: 14000, bike-02: 8000 | **8999** |
| 5 | Watermark 8999 ≥ 8000: **`onTimer(8000)` của bike-02** | bike-01: 14000 | 8999 |
| 6 | Hết dữ liệu, watermark lên `Long.MAX_VALUE`: `onTimer(14000)` của bike-01 | không còn | MAX |

Ba điều quan trọng:

1. **Timer của `bike-02` chạy nhờ record của `bike-01`.** Bước 4 đẩy watermark lên 8999, vượt mốc 8000 của `bike-02`, dù `bike-02` không có record mới.
2. **Timer đã hủy không chạy.** Watermark 8999 đã vượt 6000 và 7000, nhưng hai timer đó đã bị hủy ở bước 2 và 4.
3. **Timer cuối chạy khi dữ liệu hết.** Source có giới hạn đọc xong, Flink đẩy watermark lên cực đại để chạy mọi timer còn lại. Với Kafka không giới hạn, timer 14000 chỉ chạy khi có record đủ mới.

## Lỗi hay gặp

**Dùng timer trên stream chưa keyBy.** Gọi `registerEventTimeTimer` trong một `ProcessFunction` thường:

```text
java.lang.UnsupportedOperationException: Setting timers is only supported on a keyed streams.
```

**Không hủy timer cũ.** Mỗi reading đặt thêm một timer mà không hủy cái cũ, nên `onTimer` chạy nhiều lần và gửi cảnh báo sai. Luôn lưu mốc timer vào state nếu cần hủy.

**Chờ timer event-time chạy khi không có dữ liệu mới.** Event-time timer chỉ chạy khi watermark tăng, tức là khi có record mới. Nếu **toàn bộ** nguồn im lặng, watermark đứng yên và timer không chạy. Cần cảnh báo theo giờ thật thì dùng processing-time timer.

## Thử thêm

Đổi [dòng 42](../src/main/java/learn/flink/operators/TimerDemo.java#L42) thành `TIMEOUT_MS = 8000`. Timer của `bike-02` còn chạy ở giữa luồng không?

<details>
<summary>Đáp án</summary>

Không. Timer của `bike-02` là 3000 + 8000 = 11000, mà watermark lớn nhất trước khi hết dữ liệu chỉ là 8999. Cả hai timer chỉ chạy ở cuối, theo thứ tự thời gian:

```text
timer> bike-01 t=1000 watermark=-9223372036854775808 | đặt timer 9000
timer> bike-01 t=2000 watermark=999 | hủy timer 9000 | đặt timer 10000
timer> bike-02 t=3000 watermark=1999 | đặt timer 11000
timer> bike-01 t=9000 watermark=2999 | hủy timer 10000 | đặt timer 17000
timer> bike-02 onTimer(11000) vì watermark=9223372036854775807 → im lặng 8 s
timer> bike-01 onTimer(17000) vì watermark=9223372036854775807 → im lặng 8 s
```

</details>

## Tài liệu

- [Process Function: Timers](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/process_function/#timers)

[Mục lục](../README.md) · [← 10. Watermark](10-watermark.md) · [12. Window assigner →](12-window-assigner.md)
