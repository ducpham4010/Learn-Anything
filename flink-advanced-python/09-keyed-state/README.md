# 09 · key_by, ValueState và timer

Bài này theo dõi số reading của từng xe bằng một giá trị đếm và đăng ký timer ở lần đầu gặp mỗi xe. Sau đó, bạn chủ động đưa gần hết record về cùng một key để thấy vì sao một subtask có thể chậm dù job có nhiều slot. [Mã keyed_state.py](../_shared/jobs/keyed_state.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích `key_by` chọn subtask cho từng key qua key group.
- Dùng `ValueState` và processing-time timer theo key trong `KeyedProcessFunction`.
- Nhận ra key skew từ log theo subtask, và hiểu vì sao tăng parallelism không chia được một key nóng.

## key_by xác định nơi state được đọc và cập nhật

`key_by` tính key cho từng record. Flink băm key vào một **key group**, rồi giao mỗi key group cho một subtask. Mọi record có cùng key vì vậy tới cùng subtask. Hai key khác nhau có thể ở cùng subtask nhưng mỗi key có giá trị `ValueState` riêng. `self.count.value()` trong `process_element` đọc state của **key hiện tại**, nên cùng một biến `self.count` phục vụ nhiều xe.

```mermaid
flowchart TD
    S["Hai source subtask"] --> K["key_by device ID"]
    K --> A["Keyed subtask 0"]
    K --> B["Keyed subtask 1"]
    A --> AS["State của các key được giao"]
    B --> BS["State của các key được giao"]
    A --> T["Đăng ký timer theo key"]
    B --> T
    T --> O["on_timer đọc state tại lúc callback"]
```

## State và timer trong code

```python
def open(self, runtime_context):
    self.count = runtime_context.get_state(ValueStateDescriptor("count", Types.LONG()))

def process_element(self, number, ctx):
    previous = self.count.value()
    count = 1 if previous is None else previous + 1
    self.count.update(count)
    if previous is None:
        timers = ctx.timer_service()
        timers.register_processing_time_timer(timers.current_processing_time() + 150)
    yield f"key={ctx.get_current_key()} input={number} count={count} subtask={self.subtask}"
```

| Đoạn xử lý | Điều gì xảy ra |
| --- | --- |
| `open(...)` | Chạy một lần cho mỗi subtask. Lấy tay cầm state, dùng cho mọi key được giao |
| `process_element(...)` | Đọc count cũ, tính count mới và ghi vào state của key hiện tại. Key chưa gặp thì `value()` trả `None` |
| Lần đầu có key | Đăng ký processing-time timer ở thời điểm hiện tại cộng 150 ms |
| `on_timer(...)` | Đọc count của key khi callback chạy. Nếu record mới tới trong 150 ms, count có thể đã tăng |

**Vì sao không dùng một `dict` Python?** `self.counts = {}` cho kết quả giống hệt khi mọi thứ chạy tốt, nhưng dict nằm trong RAM của Python worker. Worker chết là mất, checkpoint không biết tới nó, và đổi parallelism thì không chia lại được. `ValueState` do state backend trong JVM quản lý nên có cả ba khả năng đó. [Bài 15](../15-checkpoints/README.md) và [bài 16](../16-savepoints/README.md) kiểm chứng.

Processing-time timer dựa trên đồng hồ của runtime. Event-time timer chờ watermark tiến tới mốc đã đăng ký. [Process Function và timer](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/datastream/process_function.html#execution-behavior-of-timer) · [Working with State](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/fault-tolerance/state/)

## Job này trên runtime

```text
Source: Numbers -> Pace, _stream_key_by_map_operator  --HASH-->  Per-key count and first-reading timer -> Sink: Print to Std. Out
```

Với p=2, job có 2 vertex, 4 subtask, 2 slot và 2 Python worker. Đường đi của một key:

1. Hàm lambda trong `key_by` tính key, ví dụ `bike-3`. Nó chạy ở bước ẩn `_stream_key_by_map_operator`.
2. JVM băm key vào một trong 128 key group (max parallelism mặc định khi p=2).
3. Với p=2, nhóm 0–63 thuộc subtask 0, nhóm 64–127 thuộc subtask 1.
4. Mọi record của `bike-3` vì vậy luôn tới cùng một subtask, và state của `bike-3` chỉ nằm ở đó.

## Thực hành

```bash
cd flink-advanced-python/09-keyed-state
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi UI có hai slot. Job phát 24 số và chạy khoảng 4–5 giây. Đợi `FINISHED` rồi đọc log.

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
bash ../_shared/flink-job.sh run keyed_state 2 --skew false
docker compose logs --since "$FROM" taskmanager | grep -E 'state(:[0-9]+)?>'
```

Gán lại `FROM` rồi lặp lại với `--skew true`. Đếm dòng `input=` theo subtask, và tìm key nóng:

```bash
docker compose logs --since "$FROM" taskmanager | grep -c 'key=bike-0 input='
docker compose logs --since "$FROM" taskmanager | grep -oE 'input=.* subtask=[0-9]+' | grep -oE 'subtask=[0-9]+' | sort | uniq -c
```

| Lần chạy | Record của `bike-0` | Subtask 0 | Subtask 1 |
| --- | ---: | ---: | ---: |
| `--skew false` | 4/24 | 11 | 13 |
| `--skew true` | **19/24** | 3 | 21 |

Ở cả hai lần, một key chỉ xuất hiện trên một subtask. Dòng `timer key=bike-0 count=1` cho thấy timer đọc state theo key. Timer còn chờ khi nguồn hữu hạn kết thúc có thể không chạy.

**Vì sao là 19?** Khi bật skew, 18 số không chia hết cho 4 đi thẳng về `bike-0`. Số 0 chia hết cho 4 nhưng `0 % 7` cũng bằng 0, nên tổng là 19.

## Tự kiểm tra

1. **Tăng parallelism lên 4 mà `bike-0` vẫn nhận gần hết record thì sao?** Một key vẫn vào một subtask, nên subtask đó vẫn là điểm nghẽn. Khi phép tính cho phép tách rồi gộp, có thể chia key nóng thành nhiều key phụ (`bike-0#0`, `bike-0#1`), tính từng phần rồi cộng lại ở bước sau.
2. **Dòng `timer key=bike-0 count=3` nghĩa là gì?** Đã có thêm hai reading của `bike-0` sau lần đăng ký timer.
3. **Bỏ dòng `.key_by(...)` thì sao?** Submit vẫn thành công, nhưng job FAILED lúc chạy với `Exception: This state is only accessible by functions executed on a KeyedStream.` `ValueState` luôn gắn với key hiện tại, nên chỉ dùng được sau `key_by`.

## Kết thúc lab

```bash
docker compose down
```
