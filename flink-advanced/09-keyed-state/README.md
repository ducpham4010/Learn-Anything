# 09 · keyBy, ValueState và timer

Bài này theo dõi số reading của từng xe bằng một giá trị đếm và đăng ký timer ở lần đầu gặp mỗi xe. Sau đó, bạn chủ động đưa gần hết record về cùng một key để thấy vì sao một subtask có thể chậm dù job có nhiều slot. [Mã KeyedStateJob](../_shared/src/main/java/learn/flink/advanced/KeyedStateJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích `keyBy` chọn subtask cho từng key qua key group.
- Dùng `ValueState` và processing-time timer theo key trong `KeyedProcessFunction`.
- Nhận ra key skew từ log theo subtask, và hiểu vì sao tăng parallelism không chia được một key nóng.

## keyBy xác định nơi state được đọc và cập nhật

`keyBy` tạo ranh giới phân phối record. Flink ánh xạ key vào một key group, rồi giao mỗi key group cho một subtask của keyed operator. Mọi record có cùng key sẽ tới cùng subtask ở downstream khi chạy với một cấu hình parallelism. Hai key khác nhau có thể cùng subtask nhưng từng key có giá trị `ValueState` riêng. `count.value()` trong `processElement` đọc state của **key hiện tại**, nên cùng một biến handle có thể phục vụ nhiều xe.

```mermaid
flowchart TD
    S["Hai source subtasks"] --> K["keyBy device ID"]
    K --> A["Keyed subtask 0"]
    K --> B["Keyed subtask 1"]
    A --> AS["State theo key được giao"]
    B --> BS["State theo key được giao"]
    A --> T["Đăng ký timer theo key"]
    B --> T
    T --> O["onTimer đọc state tại lúc callback"]
```

Vị trí key trong hình chỉ minh họa nguyên tắc phân công. Đọc chỉ số subtask trong log để biết phân bố thực tế.

## State và timer trong code

| Đoạn xử lý | Điều gì xảy ra |
| --- | --- |
| `open(...)` khai báo `ValueStateDescriptor("count", Long.class)` | Lấy handle state từ Flink, dùng cho mọi key được giao |
| `processElement(...)` | Đọc count cũ, tính count mới và ghi lại vào state của key hiện tại |
| Lần đầu có key | Đăng ký processing-time timer ở thời gian runtime hiện tại cộng 150 ms |
| `onTimer(...)` | Đọc count của key khi callback chạy. Nếu record mới tới trong 150 ms, count có thể đã tăng |

Processing-time timer dựa trên đồng hồ của runtime. Event-time timer chờ watermark tiến tới mốc đã đăng ký. Một timer của source hữu hạn có thể chưa kịp chạy khi toàn bộ job kết thúc. [Working with State](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/) · [ProcessFunction and Timers](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/process_function/)

## Job này trên runtime

Với p=2, `keyBy` tạo edge `HASH`, nên source và operator đếm không chain được:

```text
Source: Numbers  --HASH-->  Per-key count and first-reading timer -> Sink: Print to Std. Out
```

Job có 2 vertex, 4 subtask, 2 slot. Đường đi của một key:

1. `keyBy` tính key, ví dụ `bike-3`.
2. Flink băm key vào một trong 128 key group (max parallelism mặc định khi p=2).
3. Key group thuộc một dải của một subtask: với p=2, nhóm 0–63 thuộc subtask 0, nhóm 64–127 thuộc subtask 1.
4. Mọi record của `bike-3` vì vậy luôn tới cùng một subtask, và `ValueState` của `bike-3` chỉ nằm ở subtask đó.

Chạy `bash ../_shared/flink-inspect.sh job` khi job đang chạy để thấy edge `HASH` và subtask của từng vertex. Job chỉ chạy khoảng 2 giây với 24 record, nên chạy lệnh ngay sau khi submit hoặc truyền JobID.

## Thực hành

```bash
cd flink-advanced/09-keyed-state
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi UI có hai slots. Chạy từng job một và lưu log của mỗi lần ở hai mốc riêng để so sánh. Đợi job `FINISHED` và đọc log tương ứng.

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
bash ../_shared/flink-job.sh run KeyedStateJob 2 --skew false
docker compose logs --since "$FROM" taskmanager | grep -E 'state(:[0-9]+)?>.*(key=|timer)'
```

Gán lại `FROM` rồi lặp lại với `--skew true`. Đếm 24 dòng có `input=` theo `subtask=`, và tìm key nóng:

```bash
docker compose logs --since "$FROM" taskmanager | grep 'key=bike-0 input='
docker compose logs --since "$FROM" taskmanager | sed -n 's/.* input=.* subtask=\([0-9][0-9]*\).*/\1/p' | sort | uniq -c
```

Ở cả hai lần, một key chỉ xuất hiện trên một subtask. Với skew, `bike-0` nhận **19/24** records. Hai key khác nhau vẫn có thể nằm cùng subtask. Dòng `timer key=...` cho thấy timer đọc state theo key. Những timer còn lịch sau khi nguồn bounded kết thúc có thể chưa chạy.

**Tự làm.** Dự đoán điều gì xảy ra nếu tăng parallelism mà `bike-0` vẫn nhận gần hết traffic. Một key vẫn vào một subtask. Khi phép tính hỗ trợ tách và hợp nhất aggregate, sharding khóa nóng có thể chia tải.

## Đọc kết quả theo key, rồi theo subtask

Lọc các dòng `input=` khi đếm tải để loại log callback. Trong chế độ skew, 18 số không chia hết cho 4 đi thẳng về `bike-0`. Số 0 chia hết cho 4 nhưng `0 % 7` cũng bằng 0, nên tổng của key nóng là **19/24**. Một subtask giữ toàn bộ 19 record đó. Phần còn lại có thể tiếp tục dồn vào cùng subtask do ánh xạ key group, vì vậy mức chia tải phải đọc từ log.

**Tự kiểm tra.** Nếu một dòng `timer key=bike-0 count=3` xuất hiện, có thể đã có thêm hai reading sau lần đăng ký timer. Nếu tăng parallelism, các key khác có thể chuyển sang subtask khác, còn tải của riêng `bike-0` vẫn tập trung. [Bài 16 · Rescale và state](../16-savepoints/README.md)

## Kết thúc lab

```bash
docker compose down
```
