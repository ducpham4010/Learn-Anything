# Kiến trúc Apache Flink qua các lab

Tài liệu này là bản đồ chung của khóa học. Nó trả lời ba câu hỏi mà người mới thường vướng khi lần đầu mở Flink UI:

1. **Ai làm gì?** Client, JobManager và TaskManager khác nhau ra sao, và mỗi thành phần chạy ở đâu trong lab Docker.
2. **Code Java của tôi biến thành cái gì?** Một dòng `.map(...)` trở thành operator, task, subtask, slot và thread như thế nào.
3. **Flink chạy job theo kiểu nào?** Session mode và Application mode khác nhau ở vòng đời cluster, nơi chạy `main()` và mức cô lập tài nguyên.

Đọc lần lượt từ mục 1 đến mục 7 trước khi làm [bài 01](01-cluster-anatomy/README.md) và [bài 02](02-session-vs-application/README.md). Các mục 8 đến 11 dùng để tra cứu khi làm các bài về state, recovery và chẩn đoán. Mọi con số trong tài liệu, như số vertex, tên thread hay dung lượng slot, lấy từ các lần chạy thật với Flink **2.3.1** trong lab, trừ chỗ ghi rõ là tính theo lý thuyết. [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/flink-architecture/) · [Mục lục khóa học](README.md)

## Mục lục

1. [Bức tranh tổng thể](#1-bức-tranh-tổng-thể)
2. [Bảng thuật ngữ](#2-bảng-thuật-ngữ)
3. [Các tiến trình trong cluster](#3-các-tiến-trình-trong-cluster)
4. [Từ code Java đến thread: bốn lớp đồ thị](#4-từ-code-java-đến-thread-bốn-lớp-đồ-thị)
5. [Task, subtask, slot: đếm cho đúng](#5-task-subtask-slot-đếm-cho-đúng)
6. [Record đi giữa các subtask thế nào](#6-record-đi-giữa-các-subtask-thế-nào)
7. [Chế độ triển khai: Session và Application](#7-chế-độ-triển-khai-session-và-application)
8. [Thời gian và state nằm ở đâu](#8-thời-gian-và-state-nằm-ở-đâu)
9. [Khi một tiến trình dừng, Flink lấy lại mốc nào](#9-khi-một-tiến-trình-dừng-flink-lấy-lại-mốc-nào)
10. [File nào có hiệu lực khi sửa cấu hình](#10-file-nào-có-hiệu-lực-khi-sửa-cấu-hình)
11. [Chẩn đoán từ triệu chứng](#11-chẩn-đoán-từ-triệu-chứng)

## 1. Bức tranh tổng thể

Một cluster Flink có hai loại tiến trình. **JobManager** điều phối: nhận job, quyết định chạy phần nào ở đâu, theo dõi và phục hồi khi có lỗi. **TaskManager** làm việc thật: đọc, biến đổi và ghi record. Bên ngoài cluster, **client** là chương trình biến code của bạn thành đồ thị công việc và nộp cho JobManager.

```mermaid
flowchart TD
    M["Client: flink run chạy main() và dựng StreamGraph"]
    subgraph JM["Tiến trình JobManager"]
        REST["REST API và Web UI :8081"]
        D["Dispatcher"]
        RM["ResourceManager"]
        JMA["JobMaster của job A"]
        JMB["JobMaster của job B"]
    end
    subgraph TMS["Các tiến trình TaskManager"]
        direction LR
        subgraph TM1["TaskManager 1: một JVM"]
            direction TB
            S11["Slot 1: các task thread"] ~~~ S12["Slot 2: các task thread"]
        end
        subgraph TM2["TaskManager 2: một JVM"]
            direction TB
            S21["Slot 1: các task thread"] ~~~ S22["Slot 2: các task thread"]
        end
        TM1 <-->|"Record đi qua mạng"| TM2
    end
    CK[("Checkpoint storage")]
    M -->|"1 · Nộp StreamGraph và JAR"| REST
    REST --> D
    D -->|"2 · Tạo một JobMaster cho mỗi job"| JMA
    D --> JMB
    JMA -->|"3 · Xin slot"| RM
    JMB --> RM
    TMS -.->|"0 · Đăng ký slot khi khởi động"| RM
    JMA -->|"4 · Deploy subtask vào slot"| TMS
    JMB --> TMS
    TMS -->|"Ghi snapshot khi checkpoint"| CK
```

Trong lab, mỗi khối trên là một thứ bạn chạm được:

| Khối | Trong Docker Compose của lab | Mở ở đâu để quan sát |
| --- | --- | --- |
| Client | Lệnh `flink run` chạy tạm trong container `jobmanager` qua [`flink-job.sh`](_shared/flink-job.sh). Đây là JVM riêng, không phải tiến trình JobManager | Output của terminal khi submit |
| JobManager | Service `jobmanager`, một JVM | [Flink UI](http://localhost:8081), REST API, `docker compose logs jobmanager` |
| TaskManager | Service `taskmanager`. `--scale taskmanager=2` tạo hai container, hai JVM | Tab **Task Managers**, `docker compose logs taskmanager`, thread dump qua REST |
| Slot | Số slot mỗi TaskManager do `taskmanager.numberOfTaskSlots` quyết định, mặc định 2 trong [`services.yaml`](_shared/services.yaml) | **Overview** → Available Task Slots, `bash ../_shared/flink-inspect.sh cluster` |
| Checkpoint storage | Named volume `flink-state` gắn vào `/flink-state` của mọi container Flink | Tab **Checkpoints**, thư mục `/flink-state/checkpoints` |
| Kafka | Service `kafka` và `topics`, chỉ có trong bài 13 và 17 | Kafka CLI trong container `kafka` |

## 2. Bảng thuật ngữ

Các thuật ngữ được nhóm theo câu hỏi mà chúng trả lời. Tên tiếng Anh được giữ nguyên để bạn tra được trong tài liệu chính thức và trong Flink UI.

### Tiến trình và thành phần

| Thuật ngữ | Nghĩa | Ví dụ trong lab |
| --- | --- | --- |
| **Client** | Chương trình chạy `main()` của bạn, xây đồ thị và nộp cho cluster. Trong Application mode, phần việc này chạy bên trong JobManager | JVM `CliFrontend` khi gọi `flink run` |
| **JobManager** | Tiến trình điều phối của cluster. Bên trong có Dispatcher, ResourceManager và một JobMaster cho mỗi job | Service `jobmanager`, cổng 8081 |
| **Dispatcher** | Nhận job qua REST, tạo JobMaster cho từng job, phục vụ Web UI | Log `Received job submission` |
| **ResourceManager** | Quản lý slot của toàn cluster: TaskManager nào có bao nhiêu slot, slot nào đang trống. Ở chế độ standalone, nó không tự khởi động thêm TaskManager | **Overview** → Total/Available Task Slots |
| **JobMaster** | Quản lý **một** job: giữ ExecutionGraph, xin slot, deploy task, theo dõi lỗi và điều phối checkpoint của job đó | Trang chi tiết của một job trong UI |
| **TaskManager** | Tiến trình worker, một JVM. Chạy các subtask, trao đổi record với TaskManager khác qua mạng | Service `taskmanager`. ID có dạng `172.20.0.3:35515-077ac2` |
| **REST API** | Giao diện HTTP của JobManager. Web UI và CLI đều gọi API này | `curl localhost:8081/overview` |

### Từ code đến đồ thị

| Thuật ngữ | Nghĩa | Ví dụ trong lab |
| --- | --- | --- |
| **Application** | Chương trình Java có `main()`. Mỗi lần gọi `env.execute()` sinh ra một job. Từ Flink 2.3, cluster quản lý application như một tầng riêng phía trên job, có ID và trạng thái riêng | `AnatomyJob.main`. Tab **Applications** trong UI, `GET /applications/overview` |
| **Job** | Một dataflow đã nộp, có JobID riêng và trạng thái như RUNNING, FINISHED, FAILED | `Cluster anatomy`, JobID 32 ký tự hex |
| **DataStream** | Đối tượng Java mô tả một luồng record cùng kiểu. Gọi `map`, `filter`… trên DataStream chỉ **khai báo** bước xử lý, chưa chạy gì | `DataStream<Reading>` |
| **Operator** | Một bước xử lý trong dataflow: source, map, filter, process, window, sink | `To reading`, `Drop negative` |
| **User function** | Code bạn viết, được operator gọi cho từng record | `ToReading.map`, `CountPerDevice.processElement` |
| **StreamGraph** | Đồ thị đầu tiên, mỗi operator là một node. Đây là thứ client nộp cho cluster | 5 node trong `AnatomyJob` |
| **JobGraph** | StreamGraph sau khi JobMaster gộp các operator chain được. Mỗi node là một **JobVertex** | 2 vertex trong `AnatomyJob` ở chế độ mặc định |
| **JobVertex (vertex)** | Một ô trên đồ thị của Flink UI. Tên ghép các operator bằng `->` | `Source: Numbers -> To reading -> Drop negative` |
| **JobEdge** | Đường nối giữa hai vertex, mang kiểu phân phối như `HASH`, `FORWARD`, `REBALANCE` | Edge `HASH` sinh ra từ `keyBy` |
| **ExecutionGraph** | Bản song song của JobGraph do JobMaster giữ: mỗi vertex nhân ra `parallelism` subtask | 4 ExecutionVertex khi p=2 |

### Thực thi và tài nguyên

| Thuật ngữ | Nghĩa | Ví dụ trong lab |
| --- | --- | --- |
| **Operator chain** | Nhóm operator liền kề được ghép để chạy trong cùng một thread, gọi nhau bằng lời gọi hàm Java thay vì gửi record qua buffer | `Count per device -> Sink: Print` |
| **Task** | Đơn vị thực thi tương ứng với một JobVertex, tức một chain. Trong tài liệu Flink, "task" thường chỉ cả vertex lẫn từng bản chạy của nó, nên bảng này tách riêng subtask | Vertex `Count per device -> Sink: Print` |
| **Subtask** | Một bản chạy song song của task. Subtask có chỉ số từ 0 đến `parallelism - 1` và chạy trong **một thread** | Thread `Count per device -> Sink: Print (2/2)#0` là subtask chỉ số 1 |
| **Attempt** | Lần thử thứ mấy của một subtask. Tăng lên khi job restart | Hậu tố `#0`, `#1` trong tên thread |
| **Parallelism** | Số subtask của một operator. Đặt bằng `flink run -p`, `env.setParallelism` hoặc `.setParallelism` trên từng operator | `flink-job.sh run AnatomyJob 2` |
| **Max parallelism** | Giới hạn trên của parallelism cho keyed state, bằng số key group. Mặc định ít nhất 128 | `env.setMaxParallelism(128)` trong `RecoveryJob` |
| **Task slot (slot)** | Một phần tài nguyên cố định của TaskManager, là đơn vị mà scheduler cấp phát. Một slot có thể chứa nhiều subtask của **các vertex khác nhau** trong cùng job | 1 TaskManager × 2 slot, mỗi slot 256 MB managed memory |
| **Slot sharing group** | Nhãn quyết định subtask nào được phép ở chung slot. Mặc định mọi operator thuộc group `default` | `.slotSharingGroup("workers")` trong `SlotsJob` |

### Dữ liệu, thời gian và trạng thái

| Thuật ngữ | Nghĩa | Ví dụ trong lab |
| --- | --- | --- |
| **Record** | Một phần tử dữ liệu đi qua dataflow | `Reading{device=bike-1, input=7, speed=20}` |
| **Partitioning** | Quy tắc chọn subtask downstream cho từng record: forward, hash (`keyBy`), rebalance, broadcast… | Mục 6 |
| **Key và key group** | `keyBy` tính key cho record. Key được băm vào một trong `maxParallelism` key group, mỗi key group thuộc đúng một subtask | `bike-0` và `bike-1` vào subtask 1, `bike-2` vào subtask 0 khi p=2 |
| **Split** | Phần dữ liệu nguồn mà một source reader đọc, ví dụ một Kafka partition hoặc một dải số | Kafka topic 3 partition → 3 split |
| **State** | Dữ liệu operator giữ giữa các record, ví dụ bộ đếm theo key | `ValueState<Long>` trong `CountPerDevice` |
| **State backend** | Nơi state đang dùng được lưu khi job chạy. Mặc định là heap của TaskManager (`hashmap`) | Mặc định của image lab |
| **Checkpoint** | Snapshot nhất quán do Flink tự tạo để phục hồi khi lỗi | Bài 15 |
| **Checkpoint barrier** | Dấu mốc Flink chèn vào luồng record để mọi operator chụp state tại cùng một ranh giới logic | Bài 15 |
| **Savepoint** | Snapshot do người vận hành chủ động tạo, dùng để nâng cấp, đổi parallelism hoặc di chuyển job | Bài 16 |
| **Watermark** | Tín hiệu "event time đã tiến tới mốc T", dùng để quyết định khi nào window đóng | Bài 11 |

## 3. Các tiến trình trong cluster

### 3.1 Client

Client là nơi `main()` của bạn chạy trong Session mode. Khi gặp `env.execute()`, client chuyển các transformation đã khai báo thành StreamGraph, rồi gửi StreamGraph cùng JAR tới REST API của JobManager. Bước gộp chain để ra JobGraph diễn ra sau đó, ở JobManager. Với `flink run -d` (detached), client in JobID rồi thoát. Job tiếp tục chạy trong cluster dù client đã tắt.

Vì `main()` chạy ở client, các dòng `System.out.println` trong `main()` hiện ở terminal submit. Ngược lại, `System.out.println` trong `map` hay `print()` sink chạy trên TaskManager, nên kết quả nằm trong `docker compose logs taskmanager`. Đây là lý do terminal submit không hiện kết quả của job.

### 3.2 JobManager

JobManager là một JVM chứa ba thành phần chính:

| Thành phần | Số lượng | Trách nhiệm | Dấu vết trong lab |
| --- | --- | --- | --- |
| Dispatcher | 1 mỗi cluster | Nhận job qua REST, khởi tạo JobMaster, phục vụ Web UI | Log `Received job submission 'Cluster anatomy'` |
| ResourceManager | 1 mỗi cluster | Theo dõi TaskManager và slot, khớp yêu cầu slot của các job với slot trống | `GET /overview`, `GET /taskmanagers` |
| JobMaster | 1 mỗi job đang chạy | Dịch StreamGraph thành JobGraph, nhân ra ExecutionGraph, xin slot, deploy subtask, xử lý lỗi, kích hoạt checkpoint | Trang job, tab **Exceptions**, **Checkpoints** |

Sơ đồ dưới đây là thứ tự sự kiện khi bạn submit một job vào cluster đã có sẵn TaskManager:

```mermaid
sequenceDiagram
    participant C as Client
    participant D as Dispatcher
    participant JMa as JobMaster
    participant RM as ResourceManager
    participant TM as TaskManager
    TM->>RM: Đăng ký, báo có 2 slot
    C->>D: Nộp StreamGraph và JAR qua REST
    D->>JMa: Tạo JobMaster cho job mới
    D-->>C: Trả JobID
    JMa->>JMa: Gộp chain ra JobGraph, dựng ExecutionGraph
    JMa->>RM: Khai báo cần N slot
    RM->>TM: Yêu cầu cấp slot cho job
    TM->>JMa: Offer slot
    JMa->>TM: Deploy subtask vào slot
    TM-->>JMa: Báo trạng thái RUNNING, heartbeat, metrics
```

Nếu không đủ slot trống, JobMaster đánh dấu job FAILED với `NoResourceAvailableException`. Thời điểm lỗi phụ thuộc tuổi của cluster. Trong khoảng startup sau khi JobManager khởi động (`resourcemanager.standalone.start-up-time`, mặc định bằng `slot.request.timeout`, 12 giây trong lab), ResourceManager chờ thêm TaskManager đăng ký. Qua khoảng đó, yêu cầu không đáp ứng được bằng slot trống hiện có bị từ chối gần như ngay, vì ResourceManager standalone không tự khởi động thêm TaskManager. Bài 02 và bài 03 tái hiện cả hai trường hợp. Trong Session mode, một JobManager phục vụ mọi job. Lỗi của JobManager vì vậy ảnh hưởng mọi job trong cluster, còn lab không cấu hình High Availability.

### 3.3 TaskManager

Mỗi TaskManager là một JVM. Khi khởi động, nó chia tài nguyên của mình thành các slot và đăng ký với ResourceManager. REST của lab cho thấy một TaskManager 1728 MB với 2 slot được chia như sau:

| Loại bộ nhớ | Cả TaskManager | Mỗi slot khi có 2 slot | Mỗi slot khi có 1 slot | Ai dùng |
| --- | ---: | ---: | ---: | --- |
| Task heap | 383 MB | 191 MB | 383 MB | Object Java do user function tạo, state backend `hashmap` |
| Managed memory | 512 MB | 256 MB | 512 MB | RocksDB, sort và hash trong batch |
| Network memory | 128 MB | 64 MB | 128 MB | Buffer gửi và nhận record giữa các task |

Số liệu lấy từ `GET /taskmanagers/<id>`. Slot chỉ **tách managed memory** một cách thật sự. Heap vẫn là heap chung của JVM, con số heap mỗi slot là phần Flink dùng để tính toán. CPU hoàn toàn không bị chia: mọi thread trong JVM tranh cùng số core của container. Vì vậy slot **không phải** CPU core, dù người ta thường đặt số slot bằng số core.

Bên trong một TaskManager:

- **Mỗi subtask chạy trong một thread riêng.** Tên thread có dạng `<tên vertex> (<chỉ số + 1>/<parallelism>)#<attempt>`, ví dụ `Source: Numbers -> To reading -> Drop negative (1/2)#0`.
- **Nhiều subtask ở cùng TaskManager** dùng chung JVM, kết nối TCP và heartbeat. Record giữa hai subtask cùng JVM vẫn đi qua buffer nếu chúng không nằm trong cùng chain.
- **Record giữa hai TaskManager** được serialize, đi qua network buffer và TCP. Đây là chi phí của shuffle, `keyBy` và rebalance.

[Task Slots and Resources](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/flink-architecture/#task-slots-and-resources) · [TaskManager memory](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/memory/mem_setup_tm/)

## 4. Từ code Java đến thread: bốn lớp đồ thị

Ví dụ xuyên suốt là [`AnatomyJob`](_shared/src/main/java/learn/flink/advanced/AnatomyJob.java), job của bài 01. Các nhãn `[0]` đến `[7]` có sẵn trong code.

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

Các dòng `[1]` đến `[6]` không xử lý record nào. Chúng chỉ ghi lại **transformation** vào `env`. Chỉ khi `[7] env.execute(...)` chạy, Flink mới dựng đồ thị qua bốn lớp:

```mermaid
flowchart TD
    subgraph L1["Lớp 1 · StreamGraph: 5 operator"]
        A1["Source: Numbers"] --> A2["To reading"] --> A3["Drop negative"] -->|"keyBy: HASH"| A4["Count per device"] --> A5["Sink: Print"]
    end
    subgraph L2["Lớp 2 · JobGraph: 2 vertex sau khi chain"]
        B1["Source: Numbers -> To reading -> Drop negative"] -->|"HASH"| B2["Count per device -> Sink: Print"]
    end
    subgraph L3["Lớp 3 · ExecutionGraph khi p=2: 4 subtask"]
        C10["Vertex 1 · subtask 0"]
        C11["Vertex 1 · subtask 1"]
        C20["Vertex 2 · subtask 0"]
        C21["Vertex 2 · subtask 1"]
        C10 --> C20
        C10 --> C21
        C11 --> C20
        C11 --> C21
    end
    subgraph L4["Lớp 4 · Thực thi: 1 TaskManager, 2 slot, 4 thread"]
        direction LR
        subgraph SL1["Slot 1"]
            direction TB
            D10["Thread: ...Drop negative (1/2)#0"] ~~~ D20["Thread: Count per device -> Sink: Print (1/2)#0"]
        end
        subgraph SL2["Slot 2"]
            direction TB
            D11["Thread: ...Drop negative (2/2)#0"] ~~~ D21["Thread: Count per device -> Sink: Print (2/2)#0"]
        end
        SL1 ~~~ SL2
    end
    L1 -->|"Gộp chain"| L2
    L2 -->|"Nhân theo parallelism"| L3
    L3 -->|"Scheduler đặt vào slot"| L4
```

| Lớp | Ai tạo | Ở đâu | Bạn thấy nó ở đâu |
| --- | --- | --- | --- |
| StreamGraph | `env.execute()` | Client trong Session mode, JobManager trong Application mode | Không hiện trực tiếp. Suy ra từ code |
| JobGraph | JobMaster, bằng bước chaining trên StreamGraph | JobManager, ở cả hai mode | Đồ thị trong Flink UI, `GET /jobs/<id>/plan` |
| ExecutionGraph | JobMaster | JobManager | Tab **SubTasks** của từng vertex, `GET /jobs/<id>/vertices/<vertex-id>` |
| Thực thi | Scheduler deploy subtask vào slot | TaskManager | Thread dump, `bash ../_shared/flink-inspect.sh threads`, log |

**Nếu bạn đọc tài liệu Flink 1.x:** ở đó client tự gộp chain và nộp JobGraph. Flink 2.x chuyển bước này sang JobManager, và client nộp StreamGraph. Một số trang trong docs 2.3 vẫn viết client nộp JobGraph, nên khóa học đối chiếu với mã nguồn bản 2.3.1: [`AbstractSessionClusterExecutor`](https://github.com/apache/flink/blob/release-2.3.1/flink-clients/src/main/java/org/apache/flink/client/deployment/executors/AbstractSessionClusterExecutor.java#L93) nộp StreamGraph, [`DefaultSchedulerFactory`](https://github.com/apache/flink/blob/release-2.3.1/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/DefaultSchedulerFactory.java#L91-L92) sinh JobGraph khi JobMaster khởi tạo scheduler.

Bảng dưới ánh xạ từng dòng code sang runtime khi chạy `AnatomyJob` với p=2 trên một TaskManager có 2 slot:

| Dòng code | Operator | Thuộc vertex (task) | Subtask | Thread đã thấy trong lab |
| --- | --- | --- | --- | --- |
| `[1] fromSource(...)` | `Source: Numbers` | Vertex 1 | 0 và 1 | `Source: Numbers -> To reading -> Drop negative (1/2)#0` và `(2/2)#0` |
| `[2] map(new ToReading())` | `To reading` | Vertex 1, chain với source | Chạy trong thread của source | Như trên |
| `[3] filter(...)` | `Drop negative` | Vertex 1 | Như trên | Như trên |
| `[4] keyBy(...)` | Không phải operator | Tạo edge `HASH` giữa hai vertex | Không có | Không có |
| `[5] process(new CountPerDevice())` | `Count per device` | Vertex 2 | 0 và 1 | `Count per device -> Sink: Print (1/2)#0` và `(2/2)#0` |
| `[6] print("anatomy")` | `Sink: Print` | Vertex 2, chain với process | Chạy trong thread của process | Như trên |
| `[0]` và `[7]` | Không phải operator | Chạy một lần trong client | Không có | JVM `CliFrontend` |

Một dòng log thật của bài 01 khi chạy hai TaskManager cho thấy record đi qua hai subtask ở hai JVM:

```text
anatomy:2> key=bike-0 input=0 speed=0 count=1 | before keyBy: [Source: Numbers -> To reading -> Drop negative (1/2)#0] @ 172.20.0.3 | after keyBy: [Count per device -> Sink: Print (2/2)#0] @ 172.20.0.4
```

Tiền tố `anatomy:2>` do print sink thêm vào. Số `2` là chỉ số subtask cộng 1, khớp với `(2/2)` trong tên thread.

## 5. Task, subtask, slot: đếm cho đúng

Năm quy tắc sau đủ để dự đoán UI trước khi submit, với cấu hình mặc định:

1. **Số operator** bằng số lời gọi tạo bước xử lý: source, `map`, `filter`, `process`, window, sink… `keyBy`, `rebalance`, `union` chỉ đổi cách nối, không tạo operator.
2. **Số vertex (task)** bằng số chain. Hai operator liền kề chain được khi edge giữa chúng là forward, cùng parallelism, cùng slot sharing group, downstream chỉ có một input và chaining không bị tắt.
3. **Số subtask** bằng tổng parallelism của các vertex.
4. **Số thread task** bằng số subtask, vì mỗi subtask là một thread.
5. **Số slot cần** bằng tổng, trên mỗi slot sharing group, của parallelism lớn nhất trong group. Với một group mặc định, số slot cần bằng parallelism lớn nhất của job. Hai subtask của **cùng** vertex không bao giờ ở chung slot.

Áp dụng cho các job trong khóa học, số liệu đo từ REST:

| Job và tham số | Operator | Vertex | Subtask và thread | Slot cần | Bài |
| --- | ---: | ---: | ---: | ---: | --- |
| `AnatomyJob` p=1 | 5 | 2 | 2 | 1 | [01](01-cluster-anatomy/README.md) |
| `AnatomyJob` p=2 | 5 | 2 | 4 | 2 | [01](01-cluster-anatomy/README.md) |
| `AnatomyJob` p=2 `--chaining false` | 5 | 5 | 10 | 2 | [01](01-cluster-anatomy/README.md) |
| `SlotsJob` p=2 | 3 | 3 | 6 | 2 | [03](03-slots-parallelism/README.md) |
| `SlotsJob` p=2 `--isolate true` | 3 | 3 | 6 | 4 | [03](03-slots-parallelism/README.md) |
| `ChainingJob` p=2 `--mode chained` | 4 | 1 | 2 | 2 | [04](04-chaining-shuffle/README.md) |
| `ChainingJob` p=2 `--mode shuffle` | 4 | 2 | 4 | 2 | [04](04-chaining-shuffle/README.md) |
| `UnionJob` p=1 | 5 | 3 | 3 | 1 | [08](08-union/README.md) |

### Những nhầm lẫn thường gặp

| Nhầm lẫn | Thực tế |
| --- | --- |
| "Slot là một CPU core" | Slot là phần chia tài nguyên để lập lịch, chỉ tách managed memory. CPU dùng chung trong JVM |
| "Slot là một thread" | Một slot thường chứa nhiều thread, mỗi thread là một subtask của một vertex khác nhau |
| "Một operator là một thread" | Thread ứng với subtask của **chain**. Ba operator chain với nhau chạy trong một thread |
| "Parallelism là số slot của cluster" | Parallelism là số bản chạy của operator. Số slot là sức chứa của cluster. Thiếu slot thì job không được deploy |
| "Hai TaskManager × 1 slot giống một TaskManager × 2 slot" | Cùng 2 slot, nhưng 2 JVM có heap, CPU và mạng riêng, và record đi qua TCP thay vì trong một JVM |
| "Tăng parallelism luôn nhanh hơn" | Một key nóng vẫn chỉ vào một subtask. Kafka source không chạy nhiều reader hơn số partition. Sink có thể là nút cổ chai |

[Jobs and Scheduling](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/internals/job_scheduling/) · [Task chaining and resource groups](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/overview/#task-chaining-and-resource-groups)

## 6. Record đi giữa các subtask thế nào

Mỗi edge trong JobGraph mang một **partitioner** quyết định record từ subtask upstream đi tới subtask downstream nào. Chỉ edge forward mới cho phép chain.

| Partitioner | Sinh ra từ | Record đi đâu | Chain được? |
| --- | --- | --- | --- |
| `FORWARD` | Mặc định giữa hai operator cùng parallelism | Subtask i → subtask i | Có |
| `HASH` | `keyBy(...)` | Subtask giữ key group của key. Cùng key luôn tới cùng subtask | Không |
| `REBALANCE` | `rebalance()` hoặc mặc định khi parallelism khác nhau | Vòng tròn qua mọi subtask downstream | Không |
| `RESCALE` | `rescale()` | Vòng tròn trong một nhóm nhỏ subtask downstream | Không |
| `BROADCAST` | `broadcast()` | Mọi subtask downstream đều nhận bản sao | Không |
| `SHUFFLE` | `shuffle()` | Ngẫu nhiên | Không |

Edge không chain có chi phí: record được serialize vào buffer, có thể đi qua mạng, rồi deserialize ở downstream. Bài 04 đo khác biệt giữa chained, unchained và rebalance.

## 7. Chế độ triển khai: Session và Application

Deployment mode trả lời hai câu hỏi: **cluster sống bao lâu và chia sẻ cho ai**, và **`main()` chạy ở đâu**.

| Tiêu chí | Session mode | Application mode |
| --- | --- | --- |
| Vòng đời cluster | Khởi động trước, sống độc lập với các job | Sinh ra cho một ứng dụng, tắt khi ứng dụng kết thúc |
| Số job | Nhiều job từ nhiều người nộp | Các job của một ứng dụng duy nhất |
| `main()` chạy ở | Client khi dùng `flink run`. JobManager khi gọi REST `/jars/<jar-id>/run-application` | JobManager |
| Nộp job thế nào | `flink run`, hoặc REST `/jars/upload` rồi `/jars/<jar-id>/run-application` | Khởi động cluster cùng JAR và tên class. REST không nhận job mới |
| Cô lập | Job dùng chung JobManager và TaskManager. TaskManager chết thì mọi job có task trên đó đều lỗi | Mỗi ứng dụng có JobManager và TaskManager riêng |
| Lệnh Docker trong lab | `jobmanager` và `taskmanager` | `standalone-job --job-classname ...` và `taskmanager` |
| Khi nào dùng | Phát triển, thử nghiệm, nhiều job ngắn, SQL Client | Job production chạy dài, cần cô lập |

Tài liệu Flink 1.x còn nhắc tới Per-Job mode, chế độ thứ ba chỉ có trên YARN. Flink 2.0 đã bỏ chế độ này. Chế độ triển khai cũng độc lập với **resource provider**: standalone (Docker trong lab), Kubernetes hoặc YARN đều có Session và Application mode. [Bài 02](02-session-vs-application/README.md) thực hành cả hai mode với cùng một JAR. [Deployment Modes](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/overview/#deployment-modes)

## 8. Thời gian và state nằm ở đâu

Dùng ví dụ reading `bike-01,10`. Source đọc một dòng, `map` parse dòng thành tuple, `flatMap` tách một payload chứa nhiều reading, `filter` giữ record theo điều kiện. Sau đó `keyBy` chọn subtask theo device ID, rồi ứng dụng có thể đếm bằng state hoặc gom theo window.

```mermaid
flowchart TD
    S["Reading tại source"] --> P["Parse và kiểm tra dữ liệu"]
    P --> K["keyBy device ID"]
    K --> A["ValueState đếm theo thiết bị"]
    K --> W["Event-time window tính trung bình"]
    E["Timestamp và watermark"] --> W
    W -->|"Window đủ điều kiện phát"| R["Aggregate theo key và window"]
    W -->|"Event tới sau mốc dọn state"| L["Side output cho event muộn"]
```

- **Key group.** `keyBy` băm key vào một trong `maxParallelism` key group, mặc định ít nhất 128. Mỗi subtask giữ một dải key group liên tục. Với p=2 và 128 key group, subtask 0 giữ nhóm 0–63, subtask 1 giữ nhóm 64–127. Khi đổi parallelism từ savepoint, Flink chuyển nguyên key group sang subtask mới. [Bài 09](09-keyed-state/README.md) · [Bài 16](16-savepoints/README.md)
- **Keyed state.** `ValueState` giữ một giá trị cho từng key. Cùng một biến `count` trong code đọc giá trị của key đang xử lý. State nằm trong state backend của TaskManager chạy subtask đó.
- **Event time và watermark.** Timestamp chọn window cho record. Watermark báo event time đã tiến tới đâu. Operator có nhiều input lấy watermark nhỏ nhất của các input đang hoạt động. [Bài 11](11-watermarks/README.md) · [Bài 12](12-windows/README.md)
- **Checkpoint storage.** Khi checkpoint, state được chụp từ state backend và ghi vào `/flink-state/checkpoints` trên volume dùng chung. [Bài 15](15-checkpoints/README.md)

## 9. Khi một tiến trình dừng, Flink lấy lại mốc nào

| Cơ chế | Khi dùng trong lab | Khôi phục gì |
| --- | --- | --- |
| Periodic hoặc manual checkpoint | Restart TaskManager khi JobManager vẫn chạy, job có restart strategy | Vị trí source và state theo checkpoint hoàn tất gần nhất |
| Stop với savepoint | Chủ động dừng rồi submit lại bằng `-s` | Snapshot được chỉ định. Job mới cần graph, operator UID và serializer tương thích |
| Kafka committed offset | Submit job mới bằng `--start committed`, không kèm snapshot | Vị trí đã commit của consumer group trên từng partition. Không phục hồi keyed state |
| Kafka transactional commit | Sink exactly-once với consumer `read_committed` | Thời điểm output đã ghi trở nên nhìn thấy được với consumer |

Ví dụ: job đã in record số 48 rồi TaskManager dừng trước checkpoint tiếp theo. Checkpoint gần nhất dừng ở mốc trước 48, nên Flink replay 48 với state đã khôi phục. Với stdout, dòng 48 có thể xuất hiện hai lần. Với Kafka sink transactional, consumer `read_committed` chỉ thấy output sau khi transaction được commit. Bài 15 chứng minh **state recovery**, bài 17 chứng minh **transaction visibility**. [Bài 15](15-checkpoints/README.md) · [Bài 16](16-savepoints/README.md) · [Bài 17](17-kafka-exactly-once/README.md)

Cluster lab chỉ có một JobManager và không bật High Availability. Nếu JobManager dừng, mọi job đang điều phối đều mất. Muốn dừng cả stack rồi chạy tiếp, tạo savepoint trước và submit lại với đường dẫn savepoint. Cluster nhiều máy cần checkpoint storage mà mọi JobManager và TaskManager cùng truy cập được, ví dụ S3 hoặc HDFS. [Checkpoint Storage](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/) · [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/)

## 10. File nào có hiệu lực khi sửa cấu hình

| Muốn biết hoặc muốn đổi | Tìm ở đâu |
| --- | --- |
| Tên Compose project, service, volume của bài | `compose.yaml` trong thư mục bài. Bài 02 có thêm `compose.application.yaml` |
| Image, số slot mặc định, slot timeout, checkpoint storage, Prometheus reporter | `FLINK_PROPERTIES` trong [`_shared/services.yaml`](_shared/services.yaml) |
| Cách build JAR và image | [`_shared/Dockerfile`](_shared/Dockerfile), [`_shared/pom.xml`](_shared/pom.xml) |
| Class, parallelism và tham số của job | Lệnh `flink-job.sh run <Class> <p> ...` và class Java tương ứng |
| Checkpoint interval, restart strategy, transaction timeout | `RecoveryJob.java`, `KafkaJob.java` và tham số lúc submit |

Từ thư mục bài, `docker compose config` in cấu hình sau khi Compose resolve `extends` và biến môi trường. Ví dụ `FLINK_SLOTS=1 docker compose config` cho thấy `taskmanager.numberOfTaskSlots: 1`. Đổi cấu hình TaskManager cần tạo lại container bằng `docker compose up -d`. `docker compose restart` chỉ khởi động lại container với cấu hình cũ.

## 11. Chẩn đoán từ triệu chứng

| Triệu chứng | Hai chỗ xem đầu tiên | Lab tái hiện |
| --- | --- | --- |
| CLI trả JobID nhưng job không chạy | Total/available slots trong **Overview** và lỗi trong **Exceptions** | [03 · Slots](03-slots-parallelism/README.md) |
| Hai phép map hiện chung một ô | Tên đầy đủ của vertex và kiểu edge | [04 · Chaining](04-chaining-shuffle/README.md) |
| Job FINISHED nhưng terminal submit trống | `docker compose logs taskmanager` và loại sink trong code | [01 · Anatomy](01-cluster-anatomy/README.md) · [05 · map](05-datastream-map/README.md) |
| Một job lỗi kéo theo job khác | Các job có cùng TaskManager không, cluster đang ở Session mode không | [02 · Session và Application](02-session-vs-application/README.md) |
| Một subtask bận hơn hẳn | Số record theo subtask, tần suất theo key hoặc partition | [09 · Key skew](09-keyed-state/README.md) · [13 · Kafka](13-kafka-offsets/README.md) |
| Source bị backpressure | Busy/backpressure của task downstream, throughput từng bước | [14 · Metrics](14-metrics-backpressure/README.md) |
| Có dữ liệu nhưng window chưa phát | Timestamp đọc từ payload và `currentInputWatermark` | [11 · Watermark](11-watermarks/README.md) · [12 · Window](12-windows/README.md) |
| Worker lên lại nhưng nghi số đếm bị reset | Cùng JobID, `latest.restored`, đối chiếu count với input | [15 · Checkpoint](15-checkpoints/README.md) |
| Restore báo state không ánh xạ được | Operator UID và serializer của state | [16 · Savepoint](16-savepoints/README.md) |
| Kafka record chưa hiện với `read_committed` | Transaction còn mở hay đã commit, checkpoint mới nhất | [17 · Exactly-once](17-kafka-exactly-once/README.md) |

Từ terminal, các endpoint REST hữu ích nhất là `GET /overview` (slot), `GET /applications/overview` (application và số job của nó), `GET /jobs/<id>` (vertex), `GET /jobs/<id>/plan` (edge), `GET /jobs/<id>/vertices/<vertex-id>` (subtask và TaskManager), `GET /taskmanagers/<tm-id>/thread-dump` (thread) và `GET /jobs/<id>/checkpoints` (snapshot). Script [`flink-inspect.sh`](_shared/flink-inspect.sh) gom các lệnh đó lại. Cổng Prometheus của mỗi TaskManager được Docker cấp động, tra bằng `docker compose port taskmanager 9249`, thêm `--index 2` cho TaskManager thứ hai. [Flink REST API](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/rest_api/)
