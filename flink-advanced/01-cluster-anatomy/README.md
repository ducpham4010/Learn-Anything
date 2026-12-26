# 01 · Giải phẫu cluster: từ dòng code Java đến thread trên TaskManager

Bạn viết sáu dòng DataStream: đọc số, đổi thành reading, lọc reading lỗi, `keyBy` theo xe, đếm và in ra. Khi chạy với parallelism 2, Flink tạo **bao nhiêu task, bao nhiêu subtask, chiếm bao nhiêu slot, chạy trên những thread nào**, và một record cụ thể đi qua những đâu? Bài này cho bạn dự đoán từng con số, rồi kiểm chứng bằng Flink UI, REST API, thread dump và log. [Mã AnatomyJob](../_shared/src/main/java/learn/flink/advanced/AnatomyJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Kể tên các tiến trình của cluster (client, JobManager, TaskManager) và chỉ ra nơi quan sát từng tiến trình trong lab.
- Phân biệt **operator, task (chain), subtask, slot, thread** và ánh xạ mỗi dòng code sang các đơn vị đó.
- Tự tính số vertex, subtask và slot của một job trước khi submit.
- Lần theo một record qua hai phía của `keyBy`, kể cả khi hai phía nằm trên hai TaskManager khác nhau.

**Cần chuẩn bị:** Docker Compose v2, `curl` và `jq` trên máy host cho script [`flink-inspect.sh`](../_shared/flink-inspect.sh). Đọc trước mục 1–5 của [ARCHITECTURE.md](../ARCHITECTURE.md).

## 1. Cluster của lab gồm những gì

[`compose.yaml`](compose.yaml) khởi động một **Session cluster**: một JobManager và một TaskManager có 2 slot. Cluster chạy sẵn và chờ job. [Bài 02](../02-session-vs-application/README.md) so sánh chế độ này với Application mode.

```mermaid
flowchart TD
    subgraph HOST["Máy host"]
        direction LR
        T["Terminal: flink-job.sh và flink-inspect.sh"] ~~~ B["Trình duyệt: localhost:8081"]
    end
    subgraph JMC["Container jobmanager"]
        CLI["JVM client: flink run<br/>chạy main() rồi thoát"]
        subgraph JM["JVM JobManager"]
            D["Dispatcher và REST :8081"]
            JMA["JobMaster của job"]
            RM["ResourceManager"]
        end
    end
    subgraph TMC["Container taskmanager: một JVM"]
        direction LR
        S1["Slot 1"] ~~~ S2["Slot 2"]
    end
    T -->|"1 · docker compose exec"| CLI
    CLI -->|"2 · Nộp StreamGraph"| D
    D -->|"3 · Tạo JobMaster"| JMA
    TMC -.->|"0 · Đăng ký 2 slot"| RM
    JMA -->|"4 · Xin slot"| RM
    JMA -->|"5 · Deploy subtask"| TMC
    B -->|"Xem UI"| D
    T -->|"curl REST"| D
```

| Thành phần | Trong lab | Cách quan sát |
| --- | --- | --- |
| Client | JVM `flink run`, chạy tạm trong container `jobmanager` rồi thoát | Output của lệnh submit |
| JobManager | Service `jobmanager` | UI, `docker compose logs jobmanager` |
| TaskManager | Service `taskmanager`. ID dạng `172.20.0.3:35515-077ac2`, phần đầu là IP container | Tab **Task Managers**, `flink-inspect.sh cluster` |
| Slot | `taskmanager.numberOfTaskSlots`, lấy từ biến `FLINK_SLOTS`, mặc định 2 | **Overview**, `flink-inspect.sh cluster` |
| Thread của subtask | Thread Java trong JVM TaskManager | `flink-inspect.sh threads` hoặc tab **Thread Dump** của TaskManager |

## 2. Đọc code: mỗi dòng sinh ra gì

```java
var env = StreamExecutionEnvironment.getExecutionEnvironment();               // [0]
env.fromSource(numbers, WatermarkStrategy.noWatermarks(), "Numbers")          // [1] Source
        .map(new ToReading()).name("To reading")                              // [2] map
        .filter(reading -> reading.speed >= 0).name("Drop negative")          // [3] filter
        .keyBy(reading -> reading.device)                                     // [4] cách chia record
        .process(new CountPerDevice()).name("Count per device")               // [5] keyed process
        .print("anatomy").name("Print");                                      // [6] sink
env.execute("Cluster anatomy");                                               // [7]
```

| Nhãn | Code | Vai trò | Chạy ở đâu |
| --- | --- | --- | --- |
| `[0]` | `getExecutionEnvironment()` | Tạo môi trường để ghi lại các transformation | Client, một lần |
| `[1]` | `DataGeneratorSource` | Phát số `0, 1, 2, …` với tốc độ `--rate` (mặc định 2 record/giây cho cả job), tổng `--records` (mặc định 1000) | TaskManager |
| `[2]` | `ToReading.map` | Đổi số `n` thành `Reading`: `device = "bike-" + n % 3`, `speed = -1` nếu `n % 5 == 4`, ngược lại `(n % 5) * 10`. Ghi tên thread và IP vào `beforeKeyBy` | TaskManager |
| `[3]` | `filter(speed >= 0)` | Bỏ reading có speed âm | TaskManager |
| `[4]` | `keyBy(device)` | Không phải operator. Tạo edge `HASH` để mọi reading cùng xe tới cùng subtask | Không chạy riêng |
| `[5]` | `CountPerDevice.processElement` | Tăng `ValueState<Long>` của xe hiện tại, in cả vị trí trước và sau `keyBy` | TaskManager |
| `[6]` | `print("anatomy")` | Ghi ra stdout của TaskManager, tiền tố `anatomy>` hoặc `anatomy:<subtask+1>>` | TaskManager |
| `[7]` | `env.execute(...)` | Dựng StreamGraph rồi nộp cho JobManager. JobMaster gộp chain để ra JobGraph | Client, một lần |

`Reading` là class public với constructor rỗng và field public, nên Flink dùng POJO serializer để chuyển nó qua edge `HASH`. Hàm `where()` trả về `[tên thread] @ IP`. Tên thread của Flink có dạng `<tên vertex> (<chỉ số subtask + 1>/<parallelism>)#<attempt>`, nên chỉ cần đọc log là biết record đã qua chain nào, subtask nào và JVM nào.

**Lần theo record `n = 7` trước khi chạy:**

1. Source phát `7`.
2. `ToReading` tạo `device = bike-1` (vì `7 % 3 = 1`) và `speed = 20` (vì `7 % 5 = 2`).
3. Filter giữ lại vì `20 >= 0`.
4. `keyBy` gửi reading tới subtask giữ key `bike-1`.
5. Với p=1, các reading hợp lệ của `bike-1` trước đó chỉ có `n = 1`. `n = 4` có speed `-1` nên đã bị lọc. Vì vậy count của `bike-1` thành **2**.

## 3. Dự đoán trước khi chạy

Áp dụng năm quy tắc ở [ARCHITECTURE.md mục 5](../ARCHITECTURE.md#5-task-subtask-slot-đếm-cho-đúng):

- Có **5 operator**: Source, To reading, Drop negative, Count per device, Print.
- Source, map và filter nối nhau bằng edge forward, cùng parallelism, nên chain thành **vertex 1**. `keyBy` tạo edge `HASH` nên không chain qua được. Process và print chain thành **vertex 2**.
- Mọi operator ở chung slot sharing group `default`, nên số slot cần bằng parallelism lớn nhất.

| Thí nghiệm | Cluster | Vertex | Subtask và thread | Slot cần | Điều cần thấy |
| --- | --- | ---: | ---: | ---: | --- |
| B. p=1 | 1 TM × 2 slot | 2 | 2 | 1 | Còn 1 slot trống. `bike-1 input=7 count=2` |
| C. p=2 | 1 TM × 2 slot | 2 | 4 | 2 | Hết slot. Record đổi subtask khi qua `keyBy` |
| D. p=2, `--chaining false` | 1 TM × 2 slot | 5 | 10 | 2 | Mười thread nhưng vẫn chỉ 2 slot |
| E. p=2 | 2 TM × 1 slot | 2 | 4 | 2 | Mỗi TaskManager chạy một subtask của mỗi vertex. Một số record đi qua mạng |

## 4. Thực hành

Mọi lệnh chạy từ thư mục `flink-advanced/01-cluster-anatomy`.

### A. Khởi động cluster và đọc trạng thái rỗng

```bash
cd flink-advanced/01-cluster-anatomy
docker compose build jobmanager
docker compose up -d --no-build
```

Mở [Flink UI](http://localhost:8081), đợi **Overview** báo **1 Task Manager** và **2 Available Task Slots**. Kiểm tra bằng REST:

```bash
bash ../_shared/flink-inspect.sh cluster
```

Kết quả tham chiếu (ID TaskManager mỗi lần chạy một khác):

```text
Cluster: 1 TaskManager, 2 slot tổng, 2 slot trống, 0 job RUNNING
  TaskManager 172.20.0.3:35515-077ac2: 2 slot, 2 trống
```

Muốn xem bộ nhớ mỗi slot, chạy `curl -s localhost:8081/taskmanagers | jq '.taskmanagers[0].totalResource'`. Kết quả có `managedMemory: 512` cho cả TaskManager, chia đều cho 2 slot.

### B. Parallelism 1: lần theo một record

```bash
bash ../_shared/flink-job.sh run AnatomyJob 1
```

CLI in `Job has been submitted with JobID ...` rồi thoát. Job vẫn chạy trong cluster, khoảng 8 phút với 1000 record ở 2 record/giây. Đợi vài giây rồi đọc:

```bash
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-inspect.sh job
bash ../_shared/flink-inspect.sh threads
docker compose logs taskmanager | grep 'anatomy>' | head -8
```

Kết quả thật của lần chạy tham chiếu:

```text
Cluster: 1 TaskManager, 2 slot tổng, 1 slot trống, 1 job RUNNING
    slot đã cấp cho job bfffbbda6e741e2ac2de6546b8ba3c3c, managed memory 256 MB
Số vertex (task): 2. Số subtask: 2
  Edge: Source: Numbers -> To reading -> Drop negative --HASH--> Count per device -> Sink: Print
  thread: Count per device -> Sink: Print (1/1)#0
  thread: Source: Numbers -> To reading -> Drop negative (1/1)#0
anatomy> key=bike-1 input=7 speed=20 count=2 | before keyBy: [Source: Numbers -> To reading -> Drop negative (1/1)#0] @ 172.20.0.3 | after keyBy: [Count per device -> Sink: Print (1/1)#0] @ 172.20.0.3
```

Đối chiếu với dự đoán: 2 vertex, 2 thread, 1 slot đã cấp, còn 1 slot trống. Log không có dòng `input=4` vì reading đó có speed `-1` và bị filter. Trong UI, mở job **Cluster anatomy**: đồ thị có hai ô với tên y hệt hai vertex ở trên, mũi tên giữa chúng ghi `HASH`.

Cancel job trước khi sang thí nghiệm tiếp theo để giải phóng slot:

```bash
bash ../_shared/flink-job.sh list
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-job.sh cancel "$JOB_ID"
```

### C. Parallelism 2: bốn subtask trong hai slot

```bash
bash ../_shared/flink-job.sh run AnatomyJob 2
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-inspect.sh job
bash ../_shared/flink-inspect.sh threads
```

Kết quả tham chiếu:

```text
Cluster: 1 TaskManager, 2 slot tổng, 0 slot trống, 1 job RUNNING
Vertex "Source: Numbers -> To reading -> Drop negative", parallelism 2
  subtask 0 attempt 0 RUNNING trên TaskManager 172.20.0.3:35515-077ac2
  subtask 1 attempt 0 RUNNING trên TaskManager 172.20.0.3:35515-077ac2
Vertex "Count per device -> Sink: Print", parallelism 2
  subtask 0 attempt 0 RUNNING trên TaskManager 172.20.0.3:35515-077ac2
  subtask 1 attempt 0 RUNNING trên TaskManager 172.20.0.3:35515-077ac2
TaskManager 172.20.0.3:35515-077ac2
  thread: Count per device -> Sink: Print (1/2)#0
  thread: Count per device -> Sink: Print (2/2)#0
  thread: Source: Numbers -> To reading -> Drop negative (1/2)#0
  thread: Source: Numbers -> To reading -> Drop negative (2/2)#0
```

Bốn subtask, bốn thread, hai slot. Một slot chứa subtask 0 của cả hai vertex, slot kia chứa subtask 1. Đó là **slot sharing**: một slot có thể giữ cả pipeline của job.

Với p=2, source chia dải 0–999 thành hai split. Source subtask nào xin split trước thì nhận split đầu, nên subtask `(1/2)` có thể phát dải 0–499 hoặc 500–999 tùy lần chạy. Xem record đổi subtask khi qua `keyBy`:

```bash
docker compose logs taskmanager | grep 'anatomy:' | head -8
```

Mọi dòng của `bike-0` và `bike-1` có `after keyBy: [... (2/2)#0]`, còn `bike-2` có `after keyBy: [... (1/2)#0]`, bất kể record được phát từ source subtask nào. Đó là tác dụng của edge `HASH`: key quyết định subtask đích, không phải subtask nguồn. Tiền tố `anatomy:2>` cũng cho biết sink subtask chỉ số 1 in dòng đó. Phân bố key này cố định với cùng key, parallelism và max parallelism mặc định 128. Cancel job khi đã xem xong.

### D. Tắt chaining: mười thread, vẫn hai slot

```bash
bash ../_shared/flink-job.sh run AnatomyJob 2 --chaining false
bash ../_shared/flink-inspect.sh job
bash ../_shared/flink-inspect.sh threads
```

Kết quả tham chiếu:

```text
Số vertex (task): 5. Số subtask: 10
  Edge: Source: Numbers --FORWARD--> To reading
  Edge: To reading --FORWARD--> Drop negative
  Edge: Drop negative --HASH--> Count per device
  Edge: Count per device --FORWARD--> Sink: Print
```

Thread dump liệt kê 10 thread, từ `Source: Numbers (1/2)#0` tới `Sink: Print (2/2)#0`. `flink-inspect.sh cluster` vẫn báo 2 slot đã cấp. Tắt chaining tăng số thread và số lần chuyển record qua buffer, nhưng không tăng nhu cầu slot, vì cả năm vertex vẫn ở chung slot sharing group. Cancel job khi đã xem xong.

### E. Hai TaskManager: record đi qua mạng

Tạo lại cluster với 2 TaskManager, mỗi TaskManager 1 slot. Tổng số slot vẫn là 2.

```bash
FLINK_SLOTS=1 docker compose up -d --no-build --no-deps --scale taskmanager=2 taskmanager
bash ../_shared/flink-inspect.sh cluster
```

Đợi UI báo **2 Task Managers, 2 slots**. Ghi lại IP của từng container để đối chiếu với log:

```bash
docker compose exec --index 1 taskmanager hostname -i
docker compose exec --index 2 taskmanager hostname -i
bash ../_shared/flink-job.sh run AnatomyJob 2
bash ../_shared/flink-inspect.sh job
bash ../_shared/flink-inspect.sh threads
docker compose logs taskmanager | grep 'anatomy:' | head -8
```

Kết quả tham chiếu: subtask 0 của cả hai vertex nằm trên `172.20.0.3`, subtask 1 nằm trên `172.20.0.4`. Lần chạy của bạn có thể đảo lại. Mỗi slot nhận cả 512 MB managed memory vì TaskManager chỉ có một slot. Một dòng log cho thấy record đi qua hai JVM:

```text
taskmanager-2  | anatomy:2> key=bike-0 input=0 speed=0 count=1 | before keyBy: [Source: Numbers -> To reading -> Drop negative (1/2)#0] @ 172.20.0.3 | after keyBy: [Count per device -> Sink: Print (2/2)#0] @ 172.20.0.4
```

Record `0` được tạo ở TaskManager `172.20.0.3`, rồi serialize và gửi qua TCP sang subtask `(2/2)` ở `172.20.0.4`. Tiền tố `taskmanager-2` của Compose cho biết dòng stdout nằm ở container nào: luôn là container chạy **sink subtask**, không phải container chạy source.

## 5. Đối chiếu kết quả

| Thí nghiệm | Vertex | Subtask | Thread | Slot đã cấp | Kết quả thật |
| --- | ---: | ---: | ---: | ---: | --- |
| B. p=1 | 2 | 2 | 2 | 1/2 | `key=bike-1 input=7 speed=20 count=2` |
| C. p=2 | 2 | 4 | 4 | 2/2 | `bike-0`, `bike-1` → subtask 1. `bike-2` → subtask 0 |
| D. p=2, không chain | 5 | 10 | 10 | 2/2 | 3 edge `FORWARD`, 1 edge `HASH` |
| E. p=2, 2 TM × 1 slot | 2 | 4 | 4 | 2/2 | Record đi từ `172.20.0.3` sang `172.20.0.4` |

**Khi kết quả khác dự đoán:**

- **Job ở trạng thái CREATED hoặc FAILED với `NoResourceAvailableException`.** Job cũ còn giữ slot. Chạy `bash ../_shared/flink-job.sh list`, cancel job cũ rồi submit lại. [Bài 03](../03-slots-parallelism/README.md) đi sâu vào lỗi này.
- **`flink-inspect.sh` báo `Không có job RUNNING`.** Job đã FINISHED sau 1000 record. Submit lại, hoặc truyền JobID: `bash ../_shared/flink-inspect.sh job <JOB_ID>`.
- **Log lẫn kết quả nhiều lần chạy.** `docker compose logs` đọc cả log cũ. Lưu mốc thời gian trước khi submit bằng `FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)` rồi đọc `docker compose logs --since "$FROM" taskmanager`.
- **IP khác với tài liệu.** Docker cấp IP theo network của Compose project. Đối chiếu bằng `hostname -i` như ở bước E.

## 6. Tự kiểm tra

1. **Thêm `.map(r -> r).name("Copy")` ngay sau `filter`. Số vertex và slot đổi thế nào?** Vertex vẫn là 2 vì map mới chain vào vertex 1. Slot vẫn là 2 ở p=2.
2. **Đặt `.setParallelism(1)` cho `Count per device`, giữ p=2 cho phần còn lại.** Edge vào process vẫn là `HASH`, và process còn 1 subtask. Print sink vẫn lấy parallelism 2 của job, khác parallelism của process, nên không chain được. Flink tách sink thành vertex thứ ba và nối bằng edge `REBALANCE`. Tổng cộng có 3 vertex và 2 + 1 + 2 = 5 subtask. Slot cần vẫn là 2, bằng parallelism lớn nhất.
3. **Vì sao `[0]` và `[7]` không có thread trên TaskManager?** Hai dòng đó chạy một lần trong client để dựng và nộp đồ thị. TaskManager chỉ chạy code bên trong operator.
4. **Hai TaskManager × 1 slot và một TaskManager × 2 slot khác nhau ở đâu, nếu cùng chạy p=2?** Số slot, vertex và subtask giống nhau. Khác ở số JVM, heap và CPU riêng, và record qua `keyBy` có thể phải đi qua mạng.

Hai câu 1 và 2 là dự đoán theo quy tắc chaining. Hãy sửa code, build lại image bằng `docker compose build jobmanager` rồi kiểm chứng bằng `flink-inspect.sh job`.

## Kết thúc lab

```bash
docker compose down
```

Lệnh này xóa container và network của bài, giữ volume `flink-state`. Bài này không tạo checkpoint nên volume không chứa dữ liệu cần giữ.
