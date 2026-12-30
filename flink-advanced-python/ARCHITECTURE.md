# Kiến trúc Apache Flink qua các lab PyFlink

Tài liệu này là bản đồ chung của khóa học. Nó trả lời ba câu hỏi mà người mới thường vướng khi lần đầu mở Flink UI:

1. **Ai làm gì?** Client, JobManager, TaskManager và Python worker khác nhau ra sao, và mỗi thành phần chạy ở đâu trong lab Docker.
2. **Code Python của tôi biến thành cái gì?** Một dòng `.map(...)` trở thành operator, task, subtask, slot, thread và process như thế nào.
3. **Flink chạy job theo kiểu nào?** Session mode và Application mode khác nhau ở vòng đời cluster, nơi chạy `main()` và mức cô lập tài nguyên.

Đọc mục 1 đến 7 trước khi làm [bài 01](01-cluster-anatomy/README.md) và [bài 02](02-session-vs-application/README.md). Các mục 8 đến 11 dùng để tra cứu. Mọi con số trong tài liệu lấy từ các lần chạy thật với Flink **2.4.0** và Python **3.12** trong lab, trừ chỗ ghi rõ là tính theo lý thuyết. [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/concepts/flink-architecture/) · [PyFlink](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/) · [Mục lục khóa học](README.md)

## Mục lục

1. [Bức tranh tổng thể](#1-bức-tranh-tổng-thể)
2. [Bảng thuật ngữ](#2-bảng-thuật-ngữ)
3. [Các tiến trình trong cluster](#3-các-tiến-trình-trong-cluster)
4. [Từ code Python đến thread](#4-từ-code-python-đến-thread)
5. [Task, subtask, slot: đếm cho đúng](#5-task-subtask-slot-đếm-cho-đúng)
6. [Record đi giữa các subtask thế nào](#6-record-đi-giữa-các-subtask-thế-nào)
7. [Chế độ triển khai: Session và Application](#7-chế-độ-triển-khai-session-và-application)
8. [Record, state và timer đi giữa JVM và Python](#8-record-state-và-timer-đi-giữa-jvm-và-python)
9. [Khi một tiến trình dừng, Flink lấy lại mốc nào](#9-khi-một-tiến-trình-dừng-flink-lấy-lại-mốc-nào)
10. [File nào có hiệu lực khi sửa cấu hình](#10-file-nào-có-hiệu-lực-khi-sửa-cấu-hình)
11. [Chẩn đoán từ triệu chứng](#11-chẩn-đoán-từ-triệu-chứng)

## 1. Bức tranh tổng thể

Một cluster Flink có hai loại tiến trình, đều là JVM. **JobManager** điều phối: nhận job, quyết định chạy phần nào ở đâu, theo dõi và phục hồi khi có lỗi. **TaskManager** làm việc thật: đọc, biến đổi và ghi record. Với job Python, mỗi TaskManager còn khởi động thêm các **Python worker** để chạy hàm bạn viết. Bên ngoài cluster, **client** biến code của bạn thành đồ thị công việc và nộp cho JobManager.

```mermaid
flowchart TD
    subgraph CL["Client: flink run -py"]
        PY["Process Python chạy main()"] <-->|"Py4J"| CJ["JVM CliFrontend dựng StreamGraph"]
    end
    subgraph JM["JVM JobManager"]
        REST["REST API và Web UI :8081"]
        D["Dispatcher"]
        RM["ResourceManager"]
        JMA["JobMaster của job"]
    end
    subgraph TM["Container TaskManager"]
        subgraph TMJ["JVM TaskManager"]
            S1["Slot 1: các task thread"]
            S2["Slot 2: các task thread"]
        end
        W1["Python worker của slot 1"]
        W2["Python worker của slot 2"]
        S1 <-->|"gRPC"| W1
        S2 <-->|"gRPC"| W2
    end
    CK[("Checkpoint storage")]
    CJ -->|"1 · Nộp StreamGraph"| REST
    REST --> D
    D -->|"2 · Tạo JobMaster"| JMA
    TMJ -.->|"0 · Đăng ký slot"| RM
    JMA -->|"3 · Xin slot"| RM
    JMA -->|"4 · Deploy subtask"| TMJ
    TMJ -->|"Ghi snapshot khi checkpoint"| CK
```

Trong lab, mỗi khối trên là một thứ bạn chạm được:

| Khối | Trong Docker Compose của lab | Mở ở đâu để quan sát |
| --- | --- | --- |
| Client | Lệnh `flink run -py` chạy tạm trong container `jobmanager` qua [`flink-job.sh`](_shared/flink-job.sh). Gồm một JVM và một process Python, tách khỏi tiến trình JobManager | Output của terminal khi submit |
| JobManager | Service `jobmanager`, một JVM | [Flink UI](http://localhost:8081), REST API, `docker compose logs jobmanager` |
| TaskManager | Service `taskmanager`. `--scale taskmanager=2` tạo hai container | Tab **Task Managers**, `docker compose logs taskmanager` |
| Python worker | Process `python -m pyflink.fn_execution.beam.beam_boot` trong container `taskmanager` | `bash ../_shared/flink-inspect.sh python` |
| Slot | Do `taskmanager.numberOfTaskSlots` quyết định, mặc định 2 trong [`services.yaml`](_shared/services.yaml) | **Overview**, `bash ../_shared/flink-inspect.sh cluster` |
| Checkpoint storage | Named volume `flink-state` gắn vào `/flink-state` | Tab **Checkpoints** |
| Kafka | Service `kafka` và `topics`, chỉ có trong bài 13 và 17 | Kafka CLI trong container `kafka` |

## 2. Bảng thuật ngữ

Tên tiếng Anh được giữ nguyên để bạn tra được trong tài liệu chính thức và trong Flink UI.

### Tiến trình và thành phần

| Thuật ngữ | Nghĩa | Ví dụ trong lab |
| --- | --- | --- |
| **Client** | Chương trình chạy `main()` của bạn, xây đồ thị và nộp cho cluster | JVM `CliFrontend` và process Python con của nó |
| **Py4J** | Thư viện cho Python gọi đối tượng Java. PyFlink dùng nó ở client để dựng đồ thị, không dùng cho từng record | `get_gateway()` trong [`backpressure.py`](_shared/jobs/backpressure.py) |
| **JobManager** | Tiến trình điều phối của cluster. Bên trong có Dispatcher, ResourceManager và một JobMaster cho mỗi job | Service `jobmanager`, cổng 8081 |
| **Dispatcher** | Nhận job qua REST, tạo JobMaster cho từng job, phục vụ Web UI | `POST` job từ `flink run` |
| **ResourceManager** | Quản lý slot của toàn cluster. Ở chế độ standalone, nó không tự khởi động thêm TaskManager | **Overview** → Total/Available Task Slots |
| **JobMaster** | Quản lý **một** job: xin slot, deploy task, theo dõi lỗi, điều phối checkpoint | Trang chi tiết của một job trong UI |
| **TaskManager** | Tiến trình worker, một JVM. Chạy các subtask, trao đổi record với TaskManager khác | ID dạng `172.20.0.3:33809-62f182` |
| **Python worker** | Process Python do TaskManager khởi động để chạy hàm của bạn. Các task Python trong cùng một slot dùng chung một worker | `pid=942` trong output bài 01 |

### Từ code đến đồ thị

| Thuật ngữ | Nghĩa | Ví dụ trong lab |
| --- | --- | --- |
| **Application** | Một lần chạy `main()`. Mỗi lần gọi `env.execute()` sinh ra một job. Cluster quản lý application như một tầng riêng phía trên job | Tab **Applications**, `GET /applications/overview` |
| **Job** | Một dataflow đã nộp, có JobID và trạng thái như RUNNING, FINISHED, FAILED | `Cluster anatomy` |
| **DataStream** | Đối tượng mô tả một luồng record. Gọi `map`, `filter` trên nó chỉ **khai báo** bước xử lý, chưa chạy gì | Kết quả của `env.from_source(...)` |
| **Operator** | Một bước xử lý trong dataflow: source, map, filter, process, window, sink | `To reading`, `Drop negative` |
| **User function** | Hàm hoặc class Python bạn viết, chạy trong Python worker cho từng record | `ToReading.map` |
| **StreamGraph** | Đồ thị mà client nộp cho cluster, sau khi các hàm Python liền kề đã được gộp | Mục 4 |
| **JobGraph** | StreamGraph sau khi JobMaster gộp các operator chain được. Mỗi node là một **vertex** | 2 vertex trong `anatomy.py` |
| **Edge** | Đường nối giữa hai vertex, mang kiểu phân phối như `HASH`, `FORWARD`, `REBALANCE` | Edge `HASH` sinh ra từ `key_by` |

### Thực thi và tài nguyên

| Thuật ngữ | Nghĩa | Ví dụ trong lab |
| --- | --- | --- |
| **Python chaining** | PyFlink gộp các hàm Python liền kề thành một operator, để record không phải qua lại giữa JVM và Python ở mỗi bước | `Pace, To reading, Drop negative` |
| **Operator chain** | Flink ghép các operator liền kề để chạy trong cùng một thread của JVM | `Count per device -> Sink: Print` |
| **Task** | Đơn vị thực thi tương ứng với một vertex, tức một chain | Vertex `Count per device -> Sink: Print` |
| **Subtask** | Một bản chạy song song của task, có chỉ số từ 0, chạy trong **một thread** của JVM | Thread `Count per device -> Sink: Print (2/2)#0` là subtask chỉ số 1 |
| **Attempt** | Lần thử thứ mấy của một subtask, tăng khi job restart | Hậu tố `#0`, `#1` trong tên thread |
| **Parallelism** | Số subtask của một operator. Đặt bằng `flink run -p`, `env.set_parallelism` hoặc `.set_parallelism` | `flink-job.sh run anatomy 2` |
| **Task slot (slot)** | Phần tài nguyên cố định của TaskManager, đơn vị mà scheduler cấp phát | 1 TaskManager × 2 slot, mỗi slot 256 MB managed memory |
| **Slot sharing group** | Nhãn quyết định subtask nào được phép ở chung slot. Mặc định mọi operator thuộc group `default` | `.slot_sharing_group("workers")` trong `slots.py` |
| **Bundle** | Nhóm record mà JVM gửi sang Python rồi chờ xử lý xong mới tính là hoàn tất | `python.fn-execution.bundle.size` |

### Dữ liệu, thời gian và trạng thái

| Thuật ngữ | Nghĩa | Ví dụ trong lab |
| --- | --- | --- |
| **TypeInformation** | Mô tả kiểu record để Flink chuyển và lưu nó. Trong Python khai báo bằng `Types` | `output_type=Types.STRING()` |
| **Key và key group** | `key_by` tính key cho record. Key được băm vào một trong `max_parallelism` key group, mỗi key group thuộc đúng một subtask | `bike-0` vào subtask 1, `bike-1` và `bike-2` vào subtask 0 khi p=2 |
| **Split** | Phần dữ liệu nguồn mà một source reader đọc | Kafka topic 3 partition → 3 split |
| **State** | Dữ liệu operator giữ giữa các record. Nằm ở phía JVM | `ValueState` trong `CountPerDevice` |
| **Checkpoint** | Snapshot nhất quán do Flink tự tạo để phục hồi khi lỗi | Bài 15 |
| **Savepoint** | Snapshot do người vận hành tạo, dùng để nâng cấp hoặc đổi parallelism | Bài 16 |
| **Watermark** | Tín hiệu "event time đã tiến tới mốc T", quyết định khi nào window đóng | Bài 11 |

## 3. Các tiến trình trong cluster

### 3.1 Client: một JVM và một process Python

`flink run -py file.py` khởi động JVM `CliFrontend`. JVM này chạy class `PythonDriver`, class đó khởi động một process Python để chạy `main()` của bạn. Khi code gọi `env.from_source(...)` hay `.map(...)`, PyFlink dùng **Py4J** gọi sang JVM để ghi lại transformation. Khi gặp `env.execute()`, JVM dựng StreamGraph và gửi nó tới REST API của JobManager. Hàm Python của bạn được `cloudpickle` đóng gói và đi kèm trong đồ thị. Với `flink run -d` (detached), client in JobID rồi thoát.

Hệ quả thực tế:

- `print()` trong `main()` hiện ở terminal submit. Còn `ds.print()` là một sink chạy trong JVM của TaskManager, nên kết quả nằm trong `docker compose logs taskmanager`.
- Hàm của bạn phải đóng gói được. Biến toàn cục giữ kết nối, lock hay đối tượng Java sẽ gây `TypeError: cannot pickle ...` lúc submit. [Bài 12](12-windows/README.md) gặp đúng lỗi này.

### 3.2 JobManager

| Thành phần | Số lượng | Trách nhiệm | Dấu vết trong lab |
| --- | --- | --- | --- |
| Dispatcher | 1 mỗi cluster | Nhận job qua REST, khởi tạo JobMaster, phục vụ Web UI | Tab **Applications** và **Jobs** |
| ResourceManager | 1 mỗi cluster | Theo dõi TaskManager và slot, khớp yêu cầu slot với slot trống | `GET /overview`, `GET /taskmanagers` |
| JobMaster | 1 mỗi job đang chạy | Dịch StreamGraph thành JobGraph, xin slot, deploy subtask, xử lý lỗi, kích hoạt checkpoint | Trang job, tab **Exceptions**, **Checkpoints** |

```mermaid
sequenceDiagram
    participant P as main() Python
    participant C as JVM client
    participant JM as JobManager
    participant TM as JVM TaskManager
    participant W as Python worker
    TM->>JM: Đăng ký, báo có 2 slot
    P->>C: Khai báo source, map, sink qua Py4J
    P->>C: env.execute()
    C->>JM: Nộp StreamGraph kèm hàm Python đã đóng gói
    JM-->>C: Trả JobID
    JM->>JM: Gộp chain, tính số slot cần
    JM->>TM: Deploy subtask vào slot
    TM->>W: Khởi động Python worker cho slot
    W-->>TM: Sẵn sàng nhận record qua gRPC
    TM-->>JM: RUNNING, heartbeat, metrics
```

Nếu không đủ slot trống, job FAILED với `NoResourceAvailableException`. Trong khoảng startup sau khi JobManager khởi động (`resourcemanager.standalone.start-up-time`, mặc định bằng `slot.request.timeout`, 12 giây trong lab), ResourceManager chờ thêm TaskManager đăng ký. Qua khoảng đó, yêu cầu không đáp ứng được bị từ chối gần như ngay. [Bài 03](03-slots-parallelism/README.md) tái hiện cả hai trường hợp.

### 3.3 TaskManager và Python worker

Mỗi TaskManager là một JVM. Khi khởi động, nó chia tài nguyên thành các slot và đăng ký với ResourceManager. Một TaskManager 1728 MB với 2 slot trong lab có 512 MB managed memory, mỗi slot 256 MB. Mặc định, Python worker dùng phần managed memory của slot (`python.fn-execution.memory.managed` là `true`).

Bên trong một container TaskManager:

- **Mỗi subtask chạy trong một thread của JVM**, tên dạng `<tên vertex> (<chỉ số + 1>/<parallelism>)#<attempt>`.
- **Mỗi slot có task Python thì có một Python worker.** Với p=2 trên TaskManager 2 slot, bài 01 đo được đúng 2 process, mỗi process khoảng 185 MB RAM, dù job có 4 subtask. Tắt chaining để có 14 subtask thì vẫn là 2 process.
- **Các task cùng slot dùng chung worker**, nên cũng dùng chung GIL của Python. Muốn code Python nặng CPU chạy song song thật, tăng parallelism để có thêm slot và thêm process.
- **Nếu Python worker chết**, JVM của TaskManager vẫn sống. Task lỗi, job restart theo restart strategy và worker mới được khởi động. [Bài 15](15-checkpoints/README.md) thử cách này.

Khởi động Python worker mất thời gian. Job chỉ có vài record trong khóa học vẫn chạy khoảng 2 giây, chủ yếu vì bước này.

[Task Slots and Resources](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/concepts/flink-architecture/#task-slots-and-resources) · [TaskManager memory](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/memory/mem_setup_tm/) · [PyFlink Configuration](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/configuration.html)

## 4. Từ code Python đến thread

Ví dụ xuyên suốt là [`anatomy.py`](_shared/jobs/anatomy.py), job của bài 01:

```python
(env.from_source(numbers, WatermarkStrategy.no_watermarks(), "Numbers")                 # [1] source, chạy trong JVM
    .map(pace(env, args.rate), output_type=Types.LONG()).name("Pace")                   # [2] map giữ nhịp
    .map(ToReading(), output_type=READING).name("To reading")                           # [3] map
    .filter(lambda reading: reading.speed >= 0).name("Drop negative")                   # [4] filter
    .key_by(lambda reading: reading.device, key_type=Types.STRING())                    # [5] tính key rồi chia record
    .process(CountPerDevice(), output_type=Types.STRING()).name("Count per device")     # [6] keyed process
    .print("anatomy").name("Print"))                                                    # [7] sink, chạy trong JVM
env.execute("Cluster anatomy")                                                          # [8]
```

Các dòng `[1]` đến `[7]` không xử lý record nào. Chúng chỉ ghi lại transformation. Khi `[8]` chạy, đồ thị đi qua các lớp sau:

```mermaid
flowchart TD
    subgraph L0["Bạn viết: 6 bước và một key_by"]
        a1["Numbers"] --> a2["Pace"] --> a3["To reading"] --> a4["Drop negative"] -->|"key_by"| a5["Count per device"] --> a6["Print"]
    end
    subgraph L1["Lớp 1 · StreamGraph: client gộp hàm Python liền kề"]
        b1["Source: Numbers"] --> b2["Pace, To reading, Drop negative, _stream_key_by_map_operator"] -->|"HASH"| b3["Count per device"] --> b4["Sink: Print"]
    end
    subgraph L2["Lớp 2 · JobGraph: JobMaster gộp chain trong JVM"]
        c1["Source: Numbers -> Pace, To reading, Drop negative, _stream_key_by_map_operator"] -->|"HASH"| c2["Count per device -> Sink: Print"]
    end
    subgraph L3["Lớp 3 · Thực thi khi p=2: 4 thread JVM, 2 Python worker"]
        direction LR
        subgraph SL1["Slot 1"]
            d1["2 thread JVM, subtask 0"] <--> e1["Python worker A"]
        end
        subgraph SL2["Slot 2"]
            d2["2 thread JVM, subtask 1"] <--> e2["Python worker B"]
        end
        SL1 ~~~ SL2
    end
    L0 --> L1
    L1 --> L2
    L2 -->|"Nhân theo parallelism, đặt vào slot"| L3
```

| Lớp | Ai tạo | Ở đâu | Bạn thấy nó ở đâu |
| --- | --- | --- | --- |
| StreamGraph | `env.execute()`, sau khi PyFlink gộp hàm Python | Client trong Session mode, JobManager trong Application mode | Dấu `,` trong tên vertex |
| JobGraph | JobMaster | JobManager | Đồ thị trong Flink UI, dấu `->` trong tên vertex |
| Thực thi | Scheduler deploy subtask vào slot | TaskManager | `flink-inspect.sh threads` và `flink-inspect.sh python` |

**`_stream_key_by_map_operator` từ đâu ra?** Bạn không viết bước này. `key_by` nhận một hàm Python để tính key, nên PyFlink chèn thêm một map chạy hàm đó trước khi JVM chia record. Trong bản Java, `keyBy` không tạo operator nào.

Bạn có thể đọc bước gộp trong mã nguồn 2.4.0: [`PythonOperatorChainingOptimizer`](https://github.com/apache/flink/blob/release-2.4.0/flink-python/pyflink/datastream/stream_execution_environment.py#L849) được gọi ở client, và [`DefaultSchedulerFactory`](https://github.com/apache/flink/blob/release-2.4.0/flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/DefaultSchedulerFactory.java#L91-L92) sinh JobGraph trên JobManager.

## 5. Task, subtask, slot: đếm cho đúng

Sáu quy tắc sau đủ để dự đoán UI trước khi submit, với cấu hình mặc định:

1. **Số bước** bằng số lời gọi tạo bước xử lý, cộng một bước ẩn cho mỗi `key_by`. `rebalance` và `union` chỉ đổi cách nối.
2. **Số vertex** bằng số chain. Hai operator liền kề chain được khi edge là forward, cùng parallelism, cùng slot sharing group, downstream chỉ có một input và chaining không bị tắt.
3. **Số subtask** bằng tổng parallelism của các vertex.
4. **Số task thread trong JVM** bằng số subtask.
5. **Số slot cần** bằng tổng, trên mỗi slot sharing group, của parallelism lớn nhất trong group. Hai subtask của **cùng** vertex không bao giờ ở chung slot.
6. **Số Python worker** bằng số slot có task Python.

| Job và tham số | Vertex | Subtask | Slot cần | Bài |
| --- | ---: | ---: | ---: | --- |
| `anatomy` p=1 | 2 | 2 | 1 | [01](01-cluster-anatomy/README.md) |
| `anatomy` p=2 | 2 | 4 | 2 | [01](01-cluster-anatomy/README.md) |
| `anatomy` p=2 `--chaining false` | 7 | 14 | 2 | [01](01-cluster-anatomy/README.md) |
| `slots` p=2 | 3 | 6 | 2 | [03](03-slots-parallelism/README.md) |
| `slots` p=2 `--isolate true` | 3 | 6 | 4 | [03](03-slots-parallelism/README.md) |
| `chaining` p=2 `--mode chained` | 1 | 2 | 2 | [04](04-chaining-shuffle/README.md) |
| `chaining` p=2 `--mode shuffle` | 2 | 4 | 2 | [04](04-chaining-shuffle/README.md) |
| `union_streams` p=1 | 3 | 3 | 1 | [08](08-union/README.md) |

### Những nhầm lẫn thường gặp

| Nhầm lẫn | Thực tế |
| --- | --- |
| "Slot là một CPU core" | Slot là phần chia tài nguyên để lập lịch, chỉ tách managed memory. Mọi slot dùng chung CPU của container |
| "Mỗi hàm Python là một process" | Mọi hàm Python của các task trong cùng slot chạy chung một worker |
| "`env.disable_operator_chaining()` tách mọi hàm Python" | Nó chỉ tắt chaining của JVM. Các hàm Python vẫn gộp cho tới khi đặt `python.operator-chaining.enabled` là `false` |
| "Print trong hàm map hiện ở terminal submit" | Hàm map chạy trong Python worker cạnh TaskManager. Tìm trong `docker compose logs taskmanager` |
| "Tăng parallelism luôn nhanh hơn" | Một key nóng vẫn chỉ vào một subtask. Kafka source không chạy nhiều reader hơn số partition |

## 6. Record đi giữa các subtask thế nào

| Partitioner | Sinh ra từ | Record đi đâu | Chain được? |
| --- | --- | --- | --- |
| `FORWARD` | Mặc định giữa hai operator cùng parallelism | Subtask i → subtask i | Có |
| `HASH` | `key_by(...)` | Subtask giữ key group của key. Cùng key luôn tới cùng subtask | Không |
| `REBALANCE` | `rebalance()` hoặc mặc định khi parallelism khác nhau | Vòng tròn qua mọi subtask downstream | Không |
| `RESCALE` | `rescale()` | Vòng tròn trong một nhóm nhỏ subtask downstream | Không |
| `BROADCAST` | `broadcast()` | Mọi subtask downstream đều nhận bản sao | Không |

Edge không chain có chi phí: record được serialize vào buffer, có thể đi qua mạng, rồi deserialize ở downstream. Với PyFlink còn thêm chi phí thứ hai: mỗi lần chuyển từ JVM sang Python và ngược lại cũng phải serialize và đi qua gRPC. [Bài 04](04-chaining-shuffle/README.md) tách hai loại chi phí này.

`env.from_collection(...)` luôn có parallelism 1. Chạy `map_csv` với p=2 thì source vẫn 1 subtask, và Flink nối sang map bằng edge `REBALANCE`.

## 7. Chế độ triển khai: Session và Application

| Tiêu chí | Session mode | Application mode |
| --- | --- | --- |
| Vòng đời cluster | Khởi động trước, sống độc lập với các job | Sinh ra cho một ứng dụng, tắt khi ứng dụng kết thúc |
| Process Python chạy `main()` do ai khởi động | JVM client khi dùng `flink run -py`. JobManager khi gọi REST `/jars/<jar-id>/run-application` | JobManager |
| Nộp job thế nào | `flink run -py file.py` | Khởi động cluster với `--job-classname org.apache.flink.client.python.PythonDriver -py file.py` |
| Cô lập | Job dùng chung JobManager và TaskManager. TaskManager chết thì mọi job có task trên đó đều lỗi | Mỗi ứng dụng có JobManager và TaskManager riêng |
| Nơi cần có Python và PyFlink | Máy client và TaskManager. Lab chạy client trong container `jobmanager`, nên mọi container dùng chung một image | JobManager và TaskManager. File `.py` phải có sẵn trong image hoặc volume |
| Khi nào dùng | Phát triển, thử nghiệm, nhiều job ngắn | Job production chạy dài, cần cô lập |

[Bài 02](02-session-vs-application/README.md) thực hành cả hai mode với cùng một file Python. [Deployment Modes](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/overview/#deployment-modes)

## 8. Record, state và timer đi giữa JVM và Python

```mermaid
sequenceDiagram
    participant N as Network buffer
    participant J as Operator trong JVM
    participant P as Hàm Python trong worker
    participant S as State backend trong JVM
    N->>J: Record tới
    J->>J: Gom vào bundle
    J->>P: Gửi bundle qua gRPC
    P->>S: Đọc state của key qua gRPC, rồi cache trong worker
    P->>P: Chạy process_element cho từng record
    P-->>J: Trả output và timer cần đăng ký
    P->>S: Ghi state đã đổi khi bundle kết thúc
    J->>N: Phát output xuống downstream
```

- **Bundle.** JVM gom tới `python.fn-execution.bundle.size` record (mặc định 1000) hoặc `python.fn-execution.bundle.time` ms (mặc định 1000), rồi chờ Python xử lý xong cả nhóm. Bundle lớn tăng thông lượng nhưng tăng độ trễ. Các job có nhịp chậm trong khóa học đặt bundle 1 record để bạn thấy kết quả ngay. [Bài 14](14-metrics-backpressure/README.md) đo tác động.
- **State nằm ở JVM.** `ValueState` trong Python chỉ là tay cầm. Giá trị nằm trong state backend của TaskManager, được cache ở worker và đưa vào checkpoint bởi JVM.
- **Key group.** `key_by` băm key vào một trong `max_parallelism` key group, mặc định ít nhất 128. Mỗi subtask giữ một dải key group liên tục. Khi đổi parallelism từ savepoint, Flink chuyển nguyên key group sang subtask mới. [Bài 09](09-keyed-state/README.md) · [Bài 16](16-savepoints/README.md)
- **Timer** được đăng ký bất đồng bộ từ Python sang JVM, nên có thể chạy muộn hơn mốc đặt một chút. [Execution behavior of timer](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/datastream/process_function.html#execution-behavior-of-timer)
- **Watermark** do operator trong JVM phát theo chu kỳ. Hàm trích timestamp là Python. [Bài 11](11-watermarks/README.md)

### Thread mode

Ngoài chế độ mặc định `process`, PyFlink có `python.execution-mode: thread`: hàm Python chạy ngay trong JVM của TaskManager, không cần worker và gRPC. Bài 14 đo được thông lượng cao hơn. Khóa học dùng `process` cho mọi bài vì hai lý do:

- Trong PyFlink 2.4.0, `get_index_of_this_subtask()` và `get_number_of_parallel_subtasks()` lỗi `AttributeError` ở thread mode. Lần thử trong lab cho `'pemja.PyJObject' object has no attribute 'getNumberOfParallelSubtasks'`. Nhiều bài cần các hàm này để in chỉ số subtask. [Mã nguồn](https://github.com/apache/flink/blob/release-2.4.0/flink-python/pyflink/fn_execution/datastream/embedded/runtime_context.py#L40-L58)
- Không phải API nào cũng hỗ trợ thread mode. Chỗ không hỗ trợ thì Flink tự lùi về `process`. [Execution Mode](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/execution_mode.html)

## 9. Khi một tiến trình dừng, Flink lấy lại mốc nào

| Cơ chế | Khi dùng trong lab | Khôi phục gì |
| --- | --- | --- |
| Periodic hoặc manual checkpoint | Python worker hoặc TaskManager chết khi JobManager vẫn chạy, job có restart strategy | Vị trí source và state theo checkpoint hoàn tất gần nhất |
| Stop với savepoint | Chủ động dừng rồi submit lại bằng `-s` | Snapshot được chỉ định. Job mới cần operator UID và kiểu state tương thích |
| Kafka committed offset | Submit job mới bằng `--start committed`, không kèm snapshot | Vị trí đã commit của consumer group. Không phục hồi keyed state |
| Kafka transactional commit | Sink exactly-once với consumer `read_committed` | Thời điểm output đã ghi trở nên nhìn thấy được với consumer |

Cluster lab chỉ có một JobManager và không bật High Availability. Nếu JobManager dừng, mọi job đang điều phối đều mất. Muốn dừng cả stack rồi chạy tiếp, tạo savepoint trước và submit lại với đường dẫn savepoint. [Bài 15](15-checkpoints/README.md) · [Bài 16](16-savepoints/README.md) · [Bài 17](17-kafka-exactly-once/README.md)

## 10. File nào có hiệu lực khi sửa cấu hình

| Muốn biết hoặc muốn đổi | Tìm ở đâu | Làm gì để có hiệu lực |
| --- | --- | --- |
| Logic của job | [`_shared/jobs/*.py`](_shared/jobs) | Submit lại. Không cần build |
| Parallelism và tham số của job | Lệnh `flink-job.sh run <job> <p> ...` | Submit lại |
| Bundle, chaining Python, restart strategy của một job | `Configuration()` trong file `.py` | Submit lại |
| Slot mặc định, checkpoint storage, bộ nhớ | `FLINK_PROPERTIES` trong [`services.yaml`](_shared/services.yaml) | `docker compose up -d` để tạo lại container |
| Thư viện Python, phiên bản Flink, Kafka connector | [`Dockerfile`](_shared/Dockerfile), [`requirements.txt`](_shared/requirements.txt) | `docker compose build jobmanager`, rồi `docker compose up -d` |

Từ thư mục bài, `docker compose config` in cấu hình sau khi Compose resolve `extends` và biến môi trường. `docker compose restart` chỉ khởi động lại container với cấu hình cũ.

## 11. Chẩn đoán từ triệu chứng

| Triệu chứng | Hai chỗ xem đầu tiên | Lab tái hiện |
| --- | --- | --- |
| CLI trả JobID nhưng job không chạy | Total/available slots trong **Overview** và lỗi trong **Exceptions** | [03 · Slots](03-slots-parallelism/README.md) |
| Job FINISHED nhưng terminal submit trống | `docker compose logs taskmanager` và loại sink trong code | [01](01-cluster-anatomy/README.md) · [05](05-datastream-map/README.md) |
| Job RUNNING, không lỗi, nhưng không có output | Kích thước bundle so với tốc độ xử lý | [14 · Bundle](14-metrics-backpressure/README.md) |
| Stack trace rất dài với `Failed to close remote bundle` | Kéo tới dòng `File "/jobs/..."` cuối cùng: đó là lỗi trong code của bạn | [05 · map](05-datastream-map/README.md) |
| `TypeError: cannot pickle ...` khi submit | Hàm đang giữ đối tượng không đóng gói được | [12 · Window](12-windows/README.md) |
| `ModuleNotFoundError` trong Python worker | Module phụ chưa được gửi bằng `-pyfs` | [README](README.md#tự-viết-job-mới) |
| Một subtask bận hơn hẳn | Số record theo subtask, tần suất theo key hoặc partition | [09](09-keyed-state/README.md) · [13](13-kafka-offsets/README.md) |
| Source bị backpressure | Busy của task downstream, throughput từng bước | [14 · Metrics](14-metrics-backpressure/README.md) |
| Checkpoint đứng ở IN_PROGRESS | Bundle đang xử lý dở, backpressure | [15 · Checkpoint](15-checkpoints/README.md) |
| Có dữ liệu nhưng window chưa phát | Timestamp và `currentInputWatermark` | [11](11-watermarks/README.md) · [12](12-windows/README.md) |
| Restore báo state không ánh xạ được | Operator UID | [16 · Savepoint](16-savepoints/README.md) |
| Kafka record chưa hiện với `read_committed` | Transaction còn mở hay đã commit, checkpoint mới nhất | [17 · Exactly-once](17-kafka-exactly-once/README.md) |

Từ terminal, các endpoint REST hữu ích nhất là `GET /overview` (slot), `GET /applications/overview`, `GET /jobs/<id>` (vertex), `GET /jobs/<id>/plan` (edge), `GET /jobs/<id>/exceptions` và `GET /jobs/<id>/checkpoints`. Cổng Prometheus của mỗi TaskManager được Docker cấp động, tra bằng `docker compose port taskmanager 9249`. [Flink REST API](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/rest_api/) · [Debugging PyFlink](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/debugging.html)
