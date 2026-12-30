# 01 · Giải phẫu cluster: từ dòng code Python đến thread và process

Bạn viết vài dòng DataStream bằng Python: đọc số, đổi thành reading, lọc reading lỗi, `key_by` theo xe, đếm và in ra. Khi chạy với parallelism 2, Flink tạo **bao nhiêu task, bao nhiêu subtask, chiếm bao nhiêu slot, và code Python của bạn chạy trong những process nào**? Bài này cho bạn dự đoán từng con số, rồi kiểm chứng bằng Flink UI, REST API, thread dump, `ps` và log. [Mã anatomy.py](../_shared/jobs/anatomy.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Kể tên các tiến trình của một job PyFlink (client, JobManager, TaskManager, Python worker) và chỉ ra nơi quan sát từng tiến trình.
- Phân biệt **operator, task (chain), subtask, slot, thread, Python worker** và ánh xạ mỗi dòng code sang các đơn vị đó.
- Tự tính số vertex, subtask và slot của một job trước khi submit.
- Lần theo một record qua hai phía của `key_by`, kể cả khi hai phía nằm trên hai TaskManager khác nhau.

**Cần chuẩn bị:** Docker Compose v2, `curl` và `jq` trên máy host. Đọc trước mục 1–5 của [ARCHITECTURE.md](../ARCHITECTURE.md).

## 1. Cluster của lab gồm những gì

[`compose.yaml`](compose.yaml) khởi động một **Session cluster**: một JobManager và một TaskManager có 2 slot. Cluster chạy sẵn và chờ job.

```mermaid
flowchart TD
    T["Terminal: flink-job.sh"]
    subgraph JMC["Container jobmanager"]
        subgraph CLI["Client, chạy rồi thoát"]
            PY["Python: main()"] <-->|"Py4J"| CJ["JVM: flink run"]
        end
        subgraph JM["JVM JobManager"]
            D["Dispatcher và REST :8081"]
            JMA["JobMaster"]
            RM["ResourceManager"]
        end
    end
    subgraph TMC["Container taskmanager"]
        TMJ["JVM TaskManager: slot 1, slot 2"]
        W1["Python worker của slot 1"]
        W2["Python worker của slot 2"]
        TMJ <-->|"gRPC"| W1
        TMJ <-->|"gRPC"| W2
    end
    T -->|"1 · docker compose exec"| CLI
    CJ -->|"2 · Nộp StreamGraph"| D
    D -->|"3 · Tạo JobMaster"| JMA
    TMJ -.->|"0 · Đăng ký 2 slot"| RM
    JMA -->|"4 · Xin slot"| RM
    JMA -->|"5 · Deploy subtask"| TMJ
```

| Thành phần | Trong lab | Cách quan sát |
| --- | --- | --- |
| Client | JVM `flink run` và process Python con, chạy tạm trong container `jobmanager` rồi thoát | Output của lệnh submit |
| JobManager | Service `jobmanager` | UI, `docker compose logs jobmanager` |
| TaskManager | Service `taskmanager`. ID dạng `172.20.0.3:33809-62f182`, phần đầu là IP container | Tab **Task Managers**, `flink-inspect.sh cluster` |
| Slot | `taskmanager.numberOfTaskSlots`, lấy từ biến `FLINK_SLOTS`, mặc định 2 | **Overview**, `flink-inspect.sh cluster` |
| Thread của subtask | Thread trong JVM TaskManager | `flink-inspect.sh threads` |
| Python worker | Process `python` trong container `taskmanager` | `flink-inspect.sh python` |

## 2. Đọc code: mỗi dòng sinh ra gì

```python
env = StreamExecutionEnvironment.get_execution_environment(config)                       # [0]
numbers = NumberSequenceSource(0, args.records - 1)
(env.from_source(numbers, WatermarkStrategy.no_watermarks(), "Numbers")                  # [1] source
    .map(pace(env, args.rate), output_type=Types.LONG()).name("Pace")                    # [2] map giữ nhịp
    .map(ToReading(), output_type=READING).name("To reading")                            # [3] map
    .filter(lambda reading: reading.speed >= 0).name("Drop negative")                    # [4] filter
    .key_by(lambda reading: reading.device, key_type=Types.STRING())                     # [5] tính key rồi chia record
    .process(CountPerDevice(), output_type=Types.STRING()).name("Count per device")      # [6] keyed process
    .print("anatomy").name("Print"))                                                     # [7] sink
env.execute("Cluster anatomy")                                                           # [8]
```

| Nhãn | Code | Vai trò | Chạy ở đâu |
| --- | --- | --- | --- |
| `[0]` | `get_execution_environment()` | Tạo môi trường để ghi lại các transformation | Process Python của client, một lần |
| `[1]` | `NumberSequenceSource` | Phát số `0, 1, 2, …`, tổng `--records` (mặc định 1000) | JVM TaskManager |
| `[2]` | `pace(...)` | Ngủ giữa hai record để cả job giữ nhịp `--rate` (mặc định 2 record/giây) | Python worker |
| `[3]` | `ToReading.map` | Đổi số `n` thành reading: `device = "bike-" + n % 3`, `speed = -1` nếu `n % 5 == 4`, ngược lại `n % 5 * 10` | Python worker |
| `[4]` | `filter(speed >= 0)` | Bỏ reading có speed âm | Python worker |
| `[5]` | `key_by(device)` | Hàm lambda tính key chạy trong một bước ẩn tên `_stream_key_by_map_operator`. Sau đó JVM chia record theo key qua edge `HASH` | Python worker, rồi JVM |
| `[6]` | `CountPerDevice.process_element` | Tăng `ValueState` của xe hiện tại, in cả vị trí trước và sau `key_by` | Python worker, state ở JVM |
| `[7]` | `print("anatomy")` | Ghi ra stdout của TaskManager, tiền tố `anatomy>` hoặc `anatomy:<subtask+1>>` | JVM TaskManager |
| `[8]` | `env.execute(...)` | Gộp các bước Python liền kề, dựng StreamGraph và nộp cho JobManager | Client, một lần |

Reading là một `Row` có tên cột, khai báo bằng `Types.ROW_NAMED`. Hàm `where()` trả về tên task kèm chỉ số subtask, PID của process đang chạy và IP của container. Chỉ cần đọc log là biết record đã qua subtask nào, process nào và máy nào.

Job đặt `python.fn-execution.bundle.size` là 1 để mỗi record được xử lý và in ra ngay. Với giá trị mặc định 1000, bạn sẽ không thấy dòng nào trong nhiều phút. [Bài 14](../14-metrics-backpressure/README.md) giải thích.

**Lần theo record `n = 7` trước khi chạy:**

1. Source phát `7`.
2. `ToReading` tạo `device = bike-1` (vì `7 % 3 = 1`) và `speed = 20` (vì `7 % 5 = 2`).
3. Filter giữ lại vì `20 >= 0`.
4. `key_by` gửi reading tới subtask giữ key `bike-1`.
5. Với p=1, các reading hợp lệ của `bike-1` trước đó chỉ có `n = 1`. `n = 4` có speed `-1` nên đã bị lọc. Vì vậy count của `bike-1` thành **2**.

## 3. Dự đoán trước khi chạy

- `Pace`, `To reading`, `Drop negative` và bước tính key là bốn hàm Python liền kề, nên PyFlink gộp thành **một** operator Python.
- Source nối với operator Python đó bằng edge forward, cùng parallelism, nên JVM chain chúng thành **vertex 1**. `key_by` tạo edge `HASH` nên không chain qua được. Process và print chain thành **vertex 2**.
- Mọi operator ở chung slot sharing group `default`, nên số slot cần bằng parallelism lớn nhất.
- Mỗi slot có task Python thì có một Python worker.

| Thí nghiệm | Cluster | Vertex | Subtask | Slot cần | Python worker | Điều cần thấy |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| B. p=1 | 1 TM × 2 slot | 2 | 2 | 1 | 1 | Hai vertex in ra cùng PID |
| C. p=2 | 1 TM × 2 slot | 2 | 4 | 2 | 2 | Record đổi PID khi qua `key_by` |
| D. p=2, `--chaining false` | 1 TM × 2 slot | 7 | 14 | 2 | 2 | Nhiều thread hơn nhưng vẫn 2 process Python |
| E. p=2 | 2 TM × 1 slot | 2 | 4 | 2 | 2 | Mỗi container một worker. Một số record đi qua mạng |

## 4. Thực hành

Mọi lệnh chạy từ thư mục `flink-advanced-python/01-cluster-anatomy`.

### A. Khởi động cluster và đọc trạng thái rỗng

```bash
cd flink-advanced-python/01-cluster-anatomy
docker compose build jobmanager
docker compose up -d --no-build
```

Mở [Flink UI](http://localhost:8081), đợi **Overview** báo **1 Task Manager** và **2 Available Task Slots**. Kiểm tra bằng terminal:

```bash
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-inspect.sh python
```

Kết quả tham chiếu (ID TaskManager mỗi lần chạy một khác):

```text
Cluster: 1 TaskManager, 2 slot tổng, 2 slot trống, 0 job RUNNING
  TaskManager 172.20.0.3:38401-995cfe: 2 slot, 2 trống
Container flink-advanced-python-01-cluster-anatomy-taskmanager-1
  (không có Python worker)
```

Chưa có job nên chưa có Python worker nào.

### B. Parallelism 1: lần theo một record

```bash
bash ../_shared/flink-job.sh run anatomy 1
```

CLI in `Job has been submitted with JobID ...` rồi thoát. Job vẫn chạy trong cluster, hơn 8 phút với 1000 record ở 2 record/giây. Đợi khoảng 10 giây rồi đọc:

```bash
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-inspect.sh job
bash ../_shared/flink-inspect.sh threads
bash ../_shared/flink-inspect.sh python
docker compose logs taskmanager | grep 'anatomy>' | head -8
```

Kết quả thật của lần chạy tham chiếu, đã lược bớt:

```text
Cluster: 1 TaskManager, 2 slot tổng, 1 slot trống, 1 job RUNNING
  TaskManager 172.20.0.3:38401-995cfe: 2 slot, 1 trống
    slot đã cấp cho job 2034d06a8941efd2c16d5ab7e428813c, managed memory 256 MB
Job "Cluster anatomy" 2034d06a8941efd2c16d5ab7e428813c RUNNING
Số vertex (task): 2. Số subtask: 2
  Edge: Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator --HASH--> Count per device -> Sink: Print
Vertex "Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator", parallelism 1
  subtask 0 attempt 0 RUNNING trên TaskManager 172.20.0.3:38401-995cfe
Vertex "Count per device -> Sink: Print", parallelism 1
  subtask 0 attempt 0 RUNNING trên TaskManager 172.20.0.3:38401-995cfe
TaskManager 172.20.0.3:38401-995cfe
  thread: Count per device -> Sink: Print (1/1)#0
  thread: Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (1/1)#0
Container flink-advanced-python-01-cluster-anatomy-taskmanager-1
  Python worker pid=764, RAM 184 MB
...
taskmanager-1  | anatomy> key=bike-1 input=1 speed=10 count=1 | before key_by: [Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (1/1)#0] pid=764 @ 172.20.0.3 | after key_by: [Count per device -> Sink: Print (1/1)#0] pid=764 @ 172.20.0.3
taskmanager-1  | anatomy> key=bike-1 input=7 speed=20 count=2 | before key_by: [Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (1/1)#0] pid=764 @ 172.20.0.3 | after key_by: [Count per device -> Sink: Print (1/1)#0] pid=764 @ 172.20.0.3
```

Đối chiếu với dự đoán: 2 vertex, 2 thread, 1 slot đã cấp, 1 Python worker. Hai phía của `key_by` là hai thread khác nhau trong JVM, nhưng in ra **cùng một PID**, vì hai task ở chung slot nên dùng chung worker. Log không có dòng `input=4` vì reading đó bị filter.

Cancel job trước khi sang thí nghiệm tiếp theo để giải phóng slot:

```bash
bash ../_shared/flink-job.sh list
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-job.sh cancel "$JOB_ID"
```

### C. Parallelism 2: bốn subtask, hai slot, hai Python worker

```bash
bash ../_shared/flink-job.sh run anatomy 2
bash ../_shared/flink-inspect.sh job
bash ../_shared/flink-inspect.sh threads
bash ../_shared/flink-inspect.sh python
docker compose logs taskmanager | grep 'anatomy:' | head -8
```

Kết quả tham chiếu:

```text
Job "Cluster anatomy" 12a64d3422a29b481ffe57a5aa0739d5 RUNNING
Số vertex (task): 2. Số subtask: 4
  Edge: Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator --HASH--> Count per device -> Sink: Print
Vertex "Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator", parallelism 2
  subtask 0 attempt 0 RUNNING trên TaskManager 172.20.0.3:38401-995cfe
  subtask 1 attempt 0 RUNNING trên TaskManager 172.20.0.3:38401-995cfe
Vertex "Count per device -> Sink: Print", parallelism 2
  subtask 0 attempt 0 RUNNING trên TaskManager 172.20.0.3:38401-995cfe
  subtask 1 attempt 0 RUNNING trên TaskManager 172.20.0.3:38401-995cfe
TaskManager 172.20.0.3:38401-995cfe
  thread: Count per device -> Sink: Print (1/2)#0
  thread: Count per device -> Sink: Print (2/2)#0
  thread: Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (1/2)#0
  thread: Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (2/2)#0
Container flink-advanced-python-01-cluster-anatomy-taskmanager-1
  Python worker pid=921, RAM 183 MB
  Python worker pid=922, RAM 182 MB
...
taskmanager-1  | anatomy:1> key=bike-2 input=500 speed=0 count=1 | before key_by: [Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (1/2)#0] pid=921 @ 172.20.0.3 | after key_by: [Count per device -> Sink: Print (1/2)#0] pid=921 @ 172.20.0.3
taskmanager-1  | anatomy:2> key=bike-0 input=501 speed=10 count=2 | before key_by: [Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (1/2)#0] pid=921 @ 172.20.0.3 | after key_by: [Count per device -> Sink: Print (2/2)#0] pid=922 @ 172.20.0.3
taskmanager-1  | anatomy:1> key=bike-1 input=1 speed=10 count=1 | before key_by: [Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (2/2)#0] pid=922 @ 172.20.0.3 | after key_by: [Count per device -> Sink: Print (1/2)#0] pid=921 @ 172.20.0.3
```

Một slot chứa subtask 0 của cả hai vertex, slot kia chứa subtask 1. Đó là **slot sharing**: một slot có thể giữ cả pipeline của job.

Với p=2, source chia dải 0–999 thành hai split, nên một subtask bắt đầu từ `0` và subtask kia từ `500`. Subtask nào nhận split nào tùy lần chạy. Mọi dòng của `bike-0` có `after key_by: [... (2/2)#0]`, còn `bike-1` và `bike-2` có `(1/2)#0`, bất kể record được phát từ source subtask nào. Đó là tác dụng của edge `HASH`: key quyết định subtask đích. Khi hai phía khác subtask, PID cũng khác, tức record đã rời process Python này, đi qua JVM rồi vào process Python kia. Cancel job khi đã xem xong.

### D. Tắt cả hai lớp chaining

```bash
bash ../_shared/flink-job.sh run anatomy 2 --chaining false
bash ../_shared/flink-inspect.sh job
bash ../_shared/flink-inspect.sh threads
bash ../_shared/flink-inspect.sh python
```

Kết quả tham chiếu:

```text
Job "Cluster anatomy" 37a4f925638181651a34ff0a803e7f21 RUNNING
Số vertex (task): 7. Số subtask: 14
  Edge: Source: Numbers --FORWARD--> Pace
  Edge: Pace --FORWARD--> To reading
  Edge: To reading --FORWARD--> Drop negative
  Edge: Drop negative --FORWARD--> _stream_key_by_map_operator
  Edge: _stream_key_by_map_operator --HASH--> Count per device
  Edge: Count per device --FORWARD--> Sink: Print
...
TaskManager 172.20.0.3:38401-995cfe
  thread: Count per device (1/2)#0
  thread: Count per device (2/2)#0
  thread: Drop negative (1/2)#0
  thread: Drop negative (2/2)#0
  thread: Pace (1/2)#0
  thread: Pace (2/2)#0
  thread: Sink: Print (1/2)#0
  thread: Sink: Print (2/2)#0
  thread: To reading (1/2)#0
  thread: To reading (2/2)#0
  thread: _stream_key_by_map_operator (1/2)#0
  thread: _stream_key_by_map_operator (2/2)#0
Container flink-advanced-python-01-cluster-anatomy-taskmanager-1
  Python worker pid=1200, RAM 184 MB
  Python worker pid=1201, RAM 184 MB
```

Mỗi bước thành một vertex riêng, kể cả bước ẩn `_stream_key_by_map_operator`. Thread dump có thể thiếu `Source: Numbers`: khi đứng riêng, source phát hết 1000 số vào buffer rất nhanh rồi FINISHED. Số slot vẫn là 2 và số Python worker vẫn là 2, vì cả bảy vertex ở chung slot sharing group.

Tham số `--chaining false` tắt **hai** thứ trong code: `python.operator-chaining.enabled` và `env.disable_operator_chaining()`. [Bài 04](../04-chaining-shuffle/README.md) tách riêng từng lớp. Cancel job khi đã xem xong.

### E. Hai TaskManager: record đi qua mạng

Tạo lại cluster với 2 TaskManager, mỗi TaskManager 1 slot. Tổng số slot vẫn là 2.

```bash
FLINK_SLOTS=1 docker compose up -d --no-build --no-deps --scale taskmanager=2 taskmanager
bash ../_shared/flink-inspect.sh cluster
```

Đợi UI báo **2 Task Managers, 2 slots**, rồi chạy:

```bash
bash ../_shared/flink-job.sh run anatomy 2
bash ../_shared/flink-inspect.sh job
bash ../_shared/flink-inspect.sh python
docker compose logs taskmanager | grep 'anatomy:' | tail -8
```

Kết quả tham chiếu:

```text
Cluster: 2 TaskManager, 2 slot tổng, 2 slot trống, 0 job RUNNING
  TaskManager 172.20.0.4:42587-ebec50: 1 slot, 1 trống
  TaskManager 172.20.0.3:40137-008b91: 1 slot, 1 trống
Job "Cluster anatomy" f16e5c586779c0b17be2822761cc627e RUNNING
Số vertex (task): 2. Số subtask: 4
  Edge: Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator --HASH--> Count per device -> Sink: Print
Vertex "Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator", parallelism 2
  subtask 0 attempt 0 RUNNING trên TaskManager 172.20.0.4:42587-ebec50
  subtask 1 attempt 0 RUNNING trên TaskManager 172.20.0.3:40137-008b91
Vertex "Count per device -> Sink: Print", parallelism 2
  subtask 0 attempt 0 RUNNING trên TaskManager 172.20.0.4:42587-ebec50
  subtask 1 attempt 0 RUNNING trên TaskManager 172.20.0.3:40137-008b91
Container flink-advanced-python-01-cluster-anatomy-taskmanager-1
  Python worker pid=758, RAM 176 MB
Container flink-advanced-python-01-cluster-anatomy-taskmanager-2
  Python worker pid=758, RAM 176 MB
...
taskmanager-2  | anatomy:1> key=bike-2 input=2 speed=20 count=2 | before key_by: [Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (1/2)#0] pid=758 @ 172.20.0.4 | after key_by: [Count per device -> Sink: Print (1/2)#0] pid=758 @ 172.20.0.4
taskmanager-2  | anatomy:1> key=bike-1 input=502 speed=20 count=2 | before key_by: [Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator (2/2)#0] pid=758 @ 172.20.0.3 | after key_by: [Count per device -> Sink: Print (1/2)#0] pid=758 @ 172.20.0.4
```

Ở dòng `input=502`, IP hai phía của `key_by` khác nhau, tức record được serialize và gửi qua TCP sang container kia. Dòng `input=2` thì cả hai phía ở cùng container. PID tình cờ giống nhau vì mỗi container đánh số process riêng, nên ở thí nghiệm này hãy so IP thay vì PID. Tiền tố `taskmanager-2` của Compose là container chạy **sink subtask**, không phải container chạy source.

## 5. Đối chiếu kết quả

| Thí nghiệm | Vertex | Subtask | Slot đã cấp | Python worker | Kết quả thật |
| --- | ---: | ---: | ---: | ---: | --- |
| B. p=1 | 2 | 2 | 1/2 | 1 | `key=bike-1 input=7 speed=20 count=2` |
| C. p=2 | 2 | 4 | 2/2 | 2 | `bike-0` → subtask 1. `bike-1`, `bike-2` → subtask 0 |
| D. p=2, không chain | 7 | 14 | 2/2 | 2 | 5 edge `FORWARD`, 1 edge `HASH` |
| E. p=2, 2 TM × 1 slot | 2 | 4 | 2/2 | 1 mỗi container | Record `input=502` đi từ `172.20.0.3` sang `172.20.0.4` |

**Khi kết quả khác dự đoán:**

- **Job FAILED với `NoResourceAvailableException`.** Job cũ còn giữ slot. Chạy `bash ../_shared/flink-job.sh list`, cancel job cũ rồi submit lại. [Bài 03](../03-slots-parallelism/README.md) đi sâu vào lỗi này.
- **Chưa thấy Python worker hay log.** Worker cần vài giây để khởi động. Đợi rồi chạy lại lệnh.
- **`flink-inspect.sh` báo `Không có job RUNNING`.** Job đã kết thúc hoặc bị cancel. Submit lại, hoặc truyền JobID: `bash ../_shared/flink-inspect.sh job <JOB_ID>`.
- **Log lẫn kết quả nhiều lần chạy.** `docker compose logs` đọc cả log cũ. Lưu mốc thời gian trước khi submit bằng `FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)` rồi đọc `docker compose logs --since "$FROM" taskmanager`.

## 6. Tự làm và tự kiểm tra

Sửa [`anatomy.py`](../_shared/jobs/anatomy.py) rồi submit lại ngay, không cần build.

1. **Thêm `.map(lambda r: r, output_type=READING).name("Copy")` ngay sau `filter`. Số vertex đổi thế nào?** Vẫn 2 vertex. Hàm mới được gộp vào operator Python: `Pace, To reading, Drop negative, Copy, _stream_key_by_map_operator`.
2. **Thêm `.set_parallelism(1)` sau `.name("Count per device")`, giữ p=2 cho phần còn lại.** Có 3 vertex và 2 + 1 + 2 = 5 subtask. Process chỉ còn 1 subtask nên không chain được với print sink ở p=2. Flink nối hai bước bằng edge `REBALANCE`. Slot cần vẫn là 2.
3. **Vì sao `[0]` và `[8]` không có thread trên TaskManager?** Hai dòng đó chạy một lần trong client để dựng và nộp đồ thị.
4. **Hai hàm Python nặng CPU ở hai vertex khác nhau, chạy p=1. Chúng có chạy song song không?** Chúng ở hai thread JVM nhưng dùng chung một Python worker, nên tranh cùng một GIL. Tăng parallelism để có thêm slot và thêm worker.

Câu 1 và 2 là kết quả đã chạy thử. Câu 4 suy ra từ việc hai vertex in cùng PID ở bước B.

## Kết thúc lab

```bash
docker compose down
```

Lệnh này xóa container và network của bài, giữ volume `flink-state`. Bài này không tạo checkpoint nên volume không chứa dữ liệu cần giữ.
