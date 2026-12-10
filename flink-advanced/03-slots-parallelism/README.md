# 03 · Slot, task và parallelism

Bạn submit một job, CLI trả JobID, nhưng job không chạy. Hoặc job chạy nhưng tăng parallelism không làm nó nhanh hơn. Hai tình huống này cần hai cách điều tra khác nhau: một bên là **thiếu sức chứa ở bước lập lịch**, một bên là **giới hạn xử lý khi đã chạy**. Lab phát 160 record, mỗi record bị map giữ 75 ms để mô phỏng I/O đồng bộ. Bạn sẽ thay đổi số slot, parallelism và slot sharing group, mỗi lần một biến, rồi đọc kết quả trên UI. [Mã SlotsJob](../_shared/src/main/java/learn/flink/advanced/SlotsJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích slot là gì, ai quyết định số slot và slot khác CPU core, thread ở đâu.
- Tính số slot một job cần từ parallelism và slot sharing group, rồi đọc lỗi `NoResourceAvailableException` khi thiếu.
- Đo tác động của parallelism với cùng workload và nêu điều kiện để nó có tác dụng.

**Nên làm trước:** [Bài 01](../01-cluster-anatomy/README.md), để quen với vertex, subtask và `flink-inspect.sh`.

## 1. Slot là gì, và không là gì

Mỗi TaskManager chia tài nguyên của mình thành một số **slot** cố định, do `taskmanager.numberOfTaskSlots` quyết định. Slot là đơn vị mà scheduler cấp phát: muốn deploy subtask, JobMaster phải xin được slot từ ResourceManager.

| Slot **là** | Slot **không phải** |
| --- | --- |
| Một phần managed memory và network memory của TaskManager. Với 2 slot, mỗi slot có 256 MB managed memory | Một CPU core. Mọi thread trong JVM tranh cùng CPU của container |
| Nơi chứa các subtask của **cùng một job**. Một slot có thể chứa subtask của nhiều vertex khác nhau | Một thread. Một slot thường chạy nhiều thread, mỗi thread là một subtask |
| Đơn vị để tính sức chứa: tổng slot của cluster bằng tổng slot mọi TaskManager | Thứ tự động tăng theo job. Ở standalone, muốn thêm slot phải thêm TaskManager hoặc đổi cấu hình |

Quy tắc chọn số slot thường gặp là đặt bằng số CPU core của TaskManager, để mỗi slot có khoảng một core. Lab dùng 1 hoặc 2 slot để dễ tạo tình huống thiếu slot.

### Slot sharing: vì sao 3 vertex ở p=2 chỉ cần 2 slot

Mặc định, mọi operator thuộc slot sharing group `default`. Flink cho phép subtask của **các vertex khác nhau** trong cùng group ở chung một slot, nhưng hai subtask của **cùng** vertex thì không. Vì vậy:

> Số slot cần = tổng, trên mỗi slot sharing group, của parallelism lớn nhất trong group đó.

Slot sharing giúp một slot chứa được cả pipeline: source, map, sink của cùng chỉ số subtask. Như vậy bước nhẹ như source không chiếm riêng một slot, và bạn không phải đếm tổng số task để biết cần bao nhiêu slot.

## 2. Code: dòng nào quyết định điều gì

```java
env.disableOperatorChaining();                                   // 3 operator thành 3 vertex riêng
env.fromSource(source, WatermarkStrategy.noWatermarks(), "Numbers")
        .slotSharingGroup("default")                             // source luôn ở group default
        .rebalance()                                             // chia record vòng tròn cho các map subtask
        .map(new SimulatedIo(delayMs)).name("Simulated I/O")     // Thread.sleep(75) mỗi record
        .slotSharingGroup(workerGroup)                           // "default" hoặc "workers" nếu --isolate true
        .print("work").name("Print results")
        .slotSharingGroup(workerGroup);
```

| Thứ cần biết | Do đâu quyết định | Giá trị trong lab |
| --- | --- | --- |
| Slot mỗi TaskManager | `taskmanager.numberOfTaskSlots` trong `FLINK_PROPERTIES`, lấy từ biến `FLINK_SLOTS` | Mặc định 2 |
| Tổng slot cluster | Số TaskManager × slot mỗi TaskManager | `--scale taskmanager=2` với 2 slot cho 4 slot |
| Parallelism của mỗi vertex | `flink run -p`, tức tham số thứ hai của `flink-job.sh run` | 1 hoặc 2 |
| Số vertex | `disableOperatorChaining()` tách 3 operator thành 3 vertex | `Source: Numbers`, `Simulated I/O`, `Sink: Print results` |
| Slot sharing group | `.slotSharingGroup(...)` sau từng operator | `default`, hoặc `default` + `workers` khi `--isolate true` |
| Thời gian chờ slot và khoảng startup của ResourceManager | `slot.request.timeout`, lấy từ `FLINK_SLOT_TIMEOUT` | 12 giây |
| Hành vi khi lỗi | `restart-strategy.type: none` | Job FAILED ngay, không thử lại |

`SimulatedIo.map` in `worker=<chỉ số subtask> parallelism=<p>`, lấy từ `getRuntimeContext().getTaskInfo()`, nên log cho biết map subtask nào xử lý record nào.

**Vì sao có `rebalance()`?** Source chia 160 số thành hai split, mỗi split 80 số. Split được giao cho source reader nào xin trước. Record nhỏ nên một reader có thể đọc xong split đầu và xin luôn split thứ hai trước khi reader kia kịp khởi động. Khi đó, nếu edge là forward, một map subtask phải xử lý gần hết 160 record. Lab đã gặp đúng trường hợp này khi chạy trên hai TaskManager: job mất 12,6 giây thay vì khoảng 6 giây. `rebalance()` chia vòng tròn từ mỗi source subtask, nên mỗi map subtask luôn nhận đúng 80 record. Edge giữa source và map vì vậy là `REBALANCE`. [Bài 04](../04-chaining-shuffle/README.md) giải thích các kiểu edge.

### Đặt subtask vào slot

```mermaid
flowchart TD
    subgraph P1["p=2, group default: cần 2 slot"]
        direction LR
        subgraph A1["Slot 1"]
            direction TB
            a1["Numbers 0"] ~~~ a2["Simulated I/O 0"] ~~~ a3["Print results 0"]
        end
        subgraph A2["Slot 2"]
            direction TB
            b1["Numbers 1"] ~~~ b2["Simulated I/O 1"] ~~~ b3["Print results 1"]
        end
        A1 ~~~ A2
    end
    subgraph P2["p=2, --isolate true: cần 4 slot"]
        direction LR
        subgraph C1["Slot 1 · default"]
            c1["Numbers 0"]
        end
        subgraph C2["Slot 2 · default"]
            c2["Numbers 1"]
        end
        subgraph C3["Slot 3 · workers"]
            direction TB
            c3["Simulated I/O 0"] ~~~ c4["Print results 0"]
        end
        subgraph C4["Slot 4 · workers"]
            direction TB
            c5["Simulated I/O 1"] ~~~ c6["Print results 1"]
        end
        C1 ~~~ C2 ~~~ C3 ~~~ C4
    end
    P1 ~~~ P2
```

| Cấu hình `SlotsJob` | Vertex | Subtask | Group `default` cần | Group `workers` cần | Tổng slot cần |
| --- | ---: | ---: | ---: | ---: | ---: |
| p=1 | 3 | 3 | 1 | — | 1 |
| p=2 | 3 | 6 | 2 | — | 2 |
| p=2, `--isolate true` | 3 | 6 | 2 | 2 | 4 |

Scheduler còn phải tìm được slot **trống** và **đủ tài nguyên**. Trên cluster dùng chung, slot đang bị job khác giữ không tính.

```mermaid
flowchart TD
    C["Compose đặt FLINK_SLOTS"] --> T["TaskManager đăng ký slot với ResourceManager"]
    S["CLI nộp JobGraph với parallelism"] --> R["JobMaster tính số slot cần"]
    R --> D{"Đủ slot trống?"}
    T --> D
    D -->|"Có"| E["Deploy subtask, job RUNNING"]
    D -->|"Không"| F["NoResourceAvailableException, job FAILED"]
```

## 3. Thực hành

Mọi lệnh chạy từ thư mục `flink-advanced/03-slots-parallelism`. Chạy từng job một và đợi job trước kết thúc.

### A. Một slot, job xin hai

```bash
cd flink-advanced/03-slots-parallelism
docker compose build jobmanager
FLINK_SLOTS=1 docker compose up -d --no-build
bash ../_shared/flink-inspect.sh cluster
```

Đợi kết quả `1 TaskManager, 1 slot tổng`. Submit với parallelism 2:

```bash
bash ../_shared/flink-job.sh run SlotsJob 2
```

CLI trả JobID ngay, vì Dispatcher đã **nhận** job. Nhận job không có nghĩa là job được **lập lịch**. Job cần 2 slot, cluster có 1, nên sau vài giây job chuyển **FAILED**. Lần đo tham chiếu mất khoảng 9 giây. Mở tab **Exceptions** của job:

```text
NoResourceAvailableException: Could not acquire the minimum required resources.
```

Có thể xem cùng lỗi trong `docker compose logs jobmanager`.

**Vì sao lúc thì chờ, lúc thì lỗi ngay?** Có hai mốc thời gian:

| Tình huống | Scheduler làm gì | Ví dụ |
| --- | --- | --- |
| JobManager mới khởi động chưa tới 12 giây | ResourceManager chờ TaskManager đăng ký thêm cho hết khoảng startup rồi mới kết luận thiếu slot | Bước A: FAILED sau khoảng 9 giây |
| Cluster đã chạy quá khoảng startup, không đủ slot trống | Báo lỗi gần như ngay lập tức, vì standalone không tự thêm TaskManager. Slot đang bị job khác giữ cũng không tính là trống | Bước C1: FAILED sau khoảng 0,1 giây. Bài 02 bước A4: FAILED sau khoảng 1 giây |

Khoảng startup do `resourcemanager.standalone.start-up-time` quyết định, mặc định bằng `slot.request.timeout`, tức 12 giây trong lab.

Với restart strategy khác `none`, job có thể thử lại nhiều lần trước khi FAILED hẳn.

### B. Cùng workload, đo p=1 và p=2

Vẫn với 1 slot, chạy parallelism 1 và đợi **FINISHED**:

```bash
bash ../_shared/flink-job.sh run SlotsJob 1
```

Ghi lại **Duration** của job trong UI. Sau đó tạo lại TaskManager với 2 slot. JobManager vẫn chạy, nên UI giữ lịch sử job:

```bash
FLINK_SLOTS=2 docker compose up -d --no-build --no-deps --force-recreate taskmanager
bash ../_shared/flink-inspect.sh cluster
```

Khi cluster báo 2 slot, chạy lại cùng 160 record, cùng 75 ms mỗi record, với p=2:

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
bash ../_shared/flink-job.sh run SlotsJob 2
```

Đợi FINISHED rồi đếm record mỗi map subtask đã xử lý:

```bash
docker compose logs --since "$FROM" taskmanager | grep -oE 'worker=[01] parallelism=2' | sort | uniq -c
```

| Parallelism | Điều cần thấy | Thời gian chờ I/O theo lý thuyết | Duration đo được |
| --- | --- | ---: | ---: |
| 1 | Cả 160 record qua một map subtask | 160 × 75 ms = 12 giây | 12,5–12,8 giây |
| 2 | `80 worker=0` và `80 worker=1` | 80 × 75 ms = 6 giây | 6,5 giây |

Duration trong UI còn gồm thời gian khởi tạo, lập lịch và truyền dữ liệu. Thời gian giảm gần một nửa vì hai map subtask chờ I/O song song. Kết quả sẽ khác nếu workload dùng nhiều CPU mà container ít core, nếu một key nóng dồn record vào một subtask ([bài 09](../09-keyed-state/README.md)), hoặc nếu sink chậm ([bài 14](../14-metrics-backpressure/README.md)).

### C. Cùng parallelism, tách slot sharing group

Vẫn với 1 TaskManager × 2 slot, chạy bản tách group:

```bash
bash ../_shared/flink-job.sh run SlotsJob 2 --isolate true
```

Job cần 4 slot nhưng cluster chỉ đăng ký 2. Cluster đã qua khoảng startup, nên job FAILED gần như ngay lập tức, khoảng 0,1 giây trong lần đo, với cùng `NoResourceAvailableException`. Thêm một TaskManager để có 4 slot:

```bash
FLINK_SLOTS=2 docker compose up -d --no-build --no-deps --scale taskmanager=2 taskmanager
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-job.sh run SlotsJob 2 --isolate true
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-inspect.sh job
```

Lần này job chạy và **FINISHED** sau khoảng 6,6 giây. `flink-inspect.sh cluster` cho thấy 4 slot trên hai TaskManager đã cấp cho cùng một JobID. Chạy `flink-inspect.sh` ngay sau khi submit, vì job chỉ chạy vài giây. Số vertex, số subtask và số map subtask không đổi. Hai slot thêm chỉ phục vụ việc tách source sang slot riêng. Vì vậy, tách slot sharing group chỉ đáng làm khi bạn muốn cô lập một bước nặng, không phải để tăng tốc.

## 4. Đối chiếu kết quả

| Bước | Cluster | Job | Kết quả đo được |
| --- | --- | --- | --- |
| A | 1 TM × 1 slot | p=2 | FAILED sau khoảng 9 giây, `NoResourceAvailableException` |
| B1 | 1 TM × 1 slot | p=1 | FINISHED, 12,8 giây, 160 record qua `worker=0` |
| B2 | 1 TM × 2 slot | p=2 | FINISHED, 6,5 giây, 80 record mỗi worker |
| C1 | 1 TM × 2 slot | p=2, `--isolate true` | FAILED sau khoảng 0,1 giây, `NoResourceAvailableException` |
| C2 | 2 TM × 2 slot | p=2, `--isolate true` | FINISHED, 6,6 giây, 80 record mỗi worker, 4 slot đã cấp |

Số liệu từ một lần chạy với Flink 1.20.6 trên Docker Desktop. Duration trên máy bạn sẽ lệch, nhưng tỉ lệ giữa p=1 và p=2 cần gần 2:1.

**Cách đọc thí nghiệm:**

1. **JobID chỉ xác nhận job đã được nhận.** Khi job không chạy, xem **Overview** (slot tổng và slot trống) và tab **Exceptions** sau timeout. Nếu tổng slot đủ mà vẫn lỗi, kiểm tra job khác có đang giữ slot không bằng `flink-inspect.sh cluster`.
2. **Khi đo thời gian, chỉ đổi một biến.** Giữ số record, độ trễ và cluster, chỉ đổi parallelism. Kiểm tra log có đủ 160 record và cả hai `worker`. Hai worker là hai **map subtask**, có thể nằm trên cùng một TaskManager.
3. **Slot sharing group đổi nhu cầu slot, không đổi khối lượng xử lý.** Số map subtask và record mỗi subtask giữ nguyên ở B2 và C2.

## 5. Tự kiểm tra

1. **Một TaskManager có 4 slot có chạy được bước C không?** Được. Scheduler chỉ cần 4 slot trống. Khác biệt là mọi subtask ở chung một JVM, chung heap và CPU, không có record đi qua mạng.
2. **Cùng 2 slot, một TaskManager × 2 slot so với hai TaskManager × 1 slot, job p=2 mặc định chạy được ở cả hai không?** Được ở cả hai. Duration có thể khác vì CPU, heap và đường đi của record khác nhau. Bài 01 bước E cho thấy record đi qua mạng khi có hai TaskManager.
3. **Job có source p=1 và map p=4, cùng group mặc định. Cần bao nhiêu slot?** 4, bằng parallelism lớn nhất trong group.
4. **Đặt `--isolate true` cho job ở câu 3, với source ở `default`, map và print ở `workers` với p=4. Cần bao nhiêu slot?** 1 + 4 = 5.

[Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/#task-slots-and-resources) · [Jobs and Scheduling](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/internals/job_scheduling/) · [Configuration](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/) · [Bài 04 · Chaining và shuffle](../04-chaining-shuffle/README.md)

## Kết thúc lab

```bash
docker compose down
```
