# 03 · Slot, task và parallelism

Bạn submit một job, CLI trả JobID, nhưng job không chạy. Hoặc job chạy nhưng tăng parallelism không làm nó nhanh như mong đợi. Hai tình huống này cần hai cách điều tra khác nhau: một bên là **thiếu sức chứa ở bước lập lịch**, một bên là **giới hạn xử lý khi đã chạy**. Lab phát 160 record, mỗi record bị map giữ 75 ms để mô phỏng I/O đồng bộ. Bạn sẽ thay đổi số slot, parallelism và slot sharing group, mỗi lần một biến. [Mã slots.py](../_shared/jobs/slots.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích slot là gì, ai quyết định số slot, và quan hệ giữa slot với Python worker.
- Tính số slot một job cần từ parallelism và slot sharing group, rồi đọc lỗi `NoResourceAvailableException` khi thiếu.
- Đo tác động của parallelism với cùng workload và tách phần thời gian khởi động Python worker.

**Nên làm trước:** [Bài 01](../01-cluster-anatomy/README.md).

## 1. Slot là gì, và không là gì

Mỗi TaskManager chia tài nguyên của mình thành một số **slot** cố định, do `taskmanager.numberOfTaskSlots` quyết định. Slot là đơn vị mà scheduler cấp phát: muốn deploy subtask, JobMaster phải xin được slot từ ResourceManager.

| Slot **là** | Slot **không phải** |
| --- | --- |
| Một phần managed memory của TaskManager. Với 2 slot, mỗi slot có 256 MB | Một CPU core. Mọi slot trong container tranh cùng CPU |
| Nơi chứa các subtask của **cùng một job**, có thể thuộc nhiều vertex khác nhau | Một thread. Một slot thường chạy nhiều thread |
| Ranh giới của Python worker: slot nào có task Python thì có một process riêng | Thứ tự động tăng theo job. Ở standalone, muốn thêm slot phải thêm TaskManager hoặc đổi cấu hình |

### Slot sharing: vì sao 3 vertex ở p=2 chỉ cần 2 slot

Mặc định, mọi operator thuộc slot sharing group `default`. Flink cho phép subtask của **các vertex khác nhau** trong cùng group ở chung một slot, nhưng hai subtask của **cùng** vertex thì không. Vì vậy:

> Số slot cần = tổng, trên mỗi slot sharing group, của parallelism lớn nhất trong group đó.

## 2. Code: dòng nào quyết định điều gì

```python
env.disable_operator_chaining()                                             # 3 operator thành 3 vertex riêng
(env.from_source(numbers, WatermarkStrategy.no_watermarks(), "Numbers")
    .slot_sharing_group("default")                                          # source luôn ở group default
    .rebalance()                                                            # chia record vòng tròn
    .map(SimulatedIo(args.delay_ms), output_type=Types.STRING())            # time.sleep(0.075) mỗi record
    .name("Simulated I/O")
    .slot_sharing_group(worker_group)                                       # "default", hoặc "workers" nếu --isolate true
    .print("work").name("Print results")
    .slot_sharing_group(worker_group))
```

| Thứ cần biết | Do đâu quyết định | Giá trị trong lab |
| --- | --- | --- |
| Slot mỗi TaskManager | `taskmanager.numberOfTaskSlots`, lấy từ biến `FLINK_SLOTS` | Mặc định 2 |
| Tổng slot cluster | Số TaskManager × slot mỗi TaskManager | `--scale taskmanager=2` với 2 slot cho 4 slot |
| Parallelism | `flink run -p`, tức tham số thứ hai của `flink-job.sh run` | 1 hoặc 2 |
| Slot sharing group | `.slot_sharing_group(...)` sau từng operator | `default`, hoặc `default` + `workers` khi `--isolate true` |
| Thời gian chờ slot và khoảng startup | `slot.request.timeout`, lấy từ `FLINK_SLOT_TIMEOUT` | 12 giây |
| Hành vi khi lỗi | `restart-strategy.type: none` | Job FAILED ngay, không thử lại |

`SimulatedIo` in `worker=<chỉ số subtask> parallelism=<p> pid=<PID>`, nên log cho biết map subtask nào, process nào xử lý record nào.

**Vì sao có `rebalance()`?** Source chia 160 số thành hai split, mỗi split 80 số. Một source subtask khởi động trước có thể đọc xong split đầu và lấy luôn split thứ hai. `rebalance()` chia vòng tròn từ mỗi source subtask, nên mỗi map subtask luôn nhận đúng 80 record. [Bài 04](../04-chaining-shuffle/README.md) giải thích các kiểu edge.

### Đặt subtask vào slot

```mermaid
flowchart TD
    subgraph P1["p=2, group default: cần 2 slot"]
        direction LR
        subgraph A1["Slot 1"]
            a1["Numbers 0, Simulated I/O 0, Print results 0"]
        end
        subgraph A2["Slot 2"]
            b1["Numbers 1, Simulated I/O 1, Print results 1"]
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
            c3["Simulated I/O 0, Print results 0"]
        end
        subgraph C4["Slot 4 · workers"]
            c4["Simulated I/O 1, Print results 1"]
        end
        C1 ~~~ C2 ~~~ C3 ~~~ C4
    end
    P1 ~~~ P2
```

| Cấu hình | Vertex | Subtask | Group `default` cần | Group `workers` cần | Tổng slot cần |
| --- | ---: | ---: | ---: | ---: | ---: |
| p=1 | 3 | 3 | 1 | — | 1 |
| p=2 | 3 | 6 | 2 | — | 2 |
| p=2, `--isolate true` | 3 | 6 | 2 | 2 | 4 |

## 3. Thực hành

Mọi lệnh chạy từ thư mục `flink-advanced-python/03-slots-parallelism`. Chạy từng job một và đợi job trước kết thúc.

### A. Một slot, job xin hai

```bash
cd flink-advanced-python/03-slots-parallelism
docker compose build jobmanager
FLINK_SLOTS=1 docker compose up -d --no-build
bash ../_shared/flink-inspect.sh cluster
```

Đợi kết quả `1 TaskManager, 1 slot tổng`. Submit với parallelism 2:

```bash
bash ../_shared/flink-job.sh run slots 2
```

CLI trả JobID ngay, vì Dispatcher đã **nhận** job. Nhận job không có nghĩa là job được **lập lịch**. Job cần 2 slot, cluster có 1, nên sau vài giây job chuyển **FAILED**. Mở tab **Exceptions** của job:

```text
NoResourceAvailableException: Could not acquire the minimum required resources.
```

**Vì sao lúc thì chờ, lúc thì lỗi ngay?**

| Tình huống | Scheduler làm gì | Ví dụ |
| --- | --- | --- |
| JobManager mới khởi động chưa tới 12 giây | ResourceManager chờ TaskManager đăng ký thêm cho hết khoảng startup rồi mới kết luận thiếu slot | Bước A: FAILED sau khoảng 8 giây trong lần đo |
| Cluster đã chạy quá khoảng startup | Báo lỗi gần như ngay, vì standalone không tự thêm TaskManager | Bước C1: FAILED sau khoảng 0,15 giây |

Khoảng startup do `resourcemanager.standalone.start-up-time` quyết định, mặc định bằng `slot.request.timeout`. Nếu bạn submit ở bước A muộn hơn 12 giây sau khi bật cluster, job cũng FAILED ngay.

### B. Cùng workload, đo p=1 và p=2

Vẫn với 1 slot, chạy parallelism 1 và đợi **FINISHED**:

```bash
bash ../_shared/flink-job.sh run slots 1
```

Ghi lại **Duration** của job trong UI. Sau đó tạo lại TaskManager với 2 slot. JobManager vẫn chạy, nên UI giữ lịch sử job:

```bash
FLINK_SLOTS=2 docker compose up -d --no-build --no-deps --force-recreate taskmanager
bash ../_shared/flink-inspect.sh cluster
```

Khi cluster báo 2 slot, chạy lại cùng 160 record với p=2:

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
bash ../_shared/flink-job.sh run slots 2
```

Đợi FINISHED rồi đếm record mỗi map subtask đã xử lý:

```bash
docker compose logs --since "$FROM" taskmanager | grep -oE 'worker=[01] parallelism=2 pid=[0-9]+' | sort | uniq -c
```

Kết quả tham chiếu:

```text
  80 worker=0 parallelism=2 pid=783
  80 worker=1 parallelism=2 pid=782
```

| Parallelism | Điều cần thấy | Thời gian chờ I/O theo lý thuyết | Duration đo được |
| --- | --- | ---: | ---: |
| 1 | Cả 160 record qua một map subtask | 160 × 75 ms = 12 giây | 14,9 giây |
| 2 | 80 record mỗi subtask, hai PID khác nhau | 80 × 75 ms = 6 giây | 8,6 giây |

Hai lần chạy đều dài hơn lý thuyết khoảng 2,5 đến 3 giây. Phần lớn là thời gian lập lịch và khởi động Python worker, không giảm khi tăng parallelism. Vì vậy job càng ngắn thì lợi ích của parallelism càng khó thấy. Hai PID khác nhau cũng cho thấy hai map subtask chạy trong hai process Python, không tranh chung GIL.

### C. Cùng parallelism, tách slot sharing group

Vẫn với 1 TaskManager × 2 slot, chạy bản tách group:

```bash
bash ../_shared/flink-job.sh run slots 2 --isolate true
```

Job cần 4 slot nhưng cluster chỉ có 2, nên job FAILED gần như ngay với cùng `NoResourceAvailableException`. Thêm một TaskManager để có 4 slot:

```bash
FLINK_SLOTS=2 docker compose up -d --no-build --no-deps --scale taskmanager=2 taskmanager
bash ../_shared/flink-inspect.sh cluster
```

Đợi cluster báo 4 slot, rồi chạy lại và xem slot đã cấp ngay trong lúc job chạy:

```bash
bash ../_shared/flink-job.sh run slots 2 --isolate true
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-inspect.sh job
```

Lần này job **FINISHED**, và cả 4 slot trên hai TaskManager được cấp cho cùng một JobID. Số map subtask không đổi. Hai slot thêm chỉ phục vụ việc tách source sang slot riêng, nên job không nhanh hơn: lần đo mất 10,1 giây, còn phải khởi động worker trên TaskManager mới. Tách slot sharing group đáng làm khi bạn muốn cô lập một bước nặng, không phải để tăng tốc.

## 4. Đối chiếu kết quả

| Bước | Cluster | Job | Kết quả đo được |
| --- | --- | --- | --- |
| A | 1 TM × 1 slot | p=2 | FAILED sau khoảng 8 giây, `NoResourceAvailableException` |
| B1 | 1 TM × 1 slot | p=1 | FINISHED, 14,9 giây, 160 record qua `worker=0` |
| B2 | 1 TM × 2 slot | p=2 | FINISHED, 8,6 giây, 80 record mỗi worker |
| C1 | 1 TM × 2 slot | p=2, `--isolate true` | FAILED sau khoảng 0,15 giây, `NoResourceAvailableException` |
| C2 | 2 TM × 2 slot | p=2, `--isolate true` | FINISHED, 10,1 giây, 80 record mỗi worker, 4 slot đã cấp |

Số liệu từ một lần chạy với Flink 2.4.0 trên Docker Desktop. Duration trên máy bạn sẽ lệch.

**Cách đọc thí nghiệm:**

1. **JobID chỉ xác nhận job đã được nhận.** Khi job không chạy, xem **Overview** (slot tổng và slot trống) và tab **Exceptions**. Nếu tổng slot đủ mà vẫn lỗi, kiểm tra job khác có đang giữ slot không bằng `flink-inspect.sh cluster`.
2. **Khi đo thời gian, chỉ đổi một biến.** Giữ số record, độ trễ và cluster, chỉ đổi parallelism.
3. **Slot sharing group đổi nhu cầu slot, không đổi khối lượng xử lý.**

## 5. Tự kiểm tra

1. **Một TaskManager có 4 slot có chạy được bước C không?** Được. Scheduler chỉ cần 4 slot trống. Khác biệt là mọi subtask ở chung một container, chung CPU và không có record đi qua mạng.
2. **Job có source p=1 và map p=4, cùng group mặc định. Cần bao nhiêu slot?** 4, bằng parallelism lớn nhất trong group.
3. **Đặt source ở `default` với p=1, map và print ở `workers` với p=4. Cần bao nhiêu slot?** 1 + 4 = 5.
4. **`SimulatedIo` thay `time.sleep` bằng vòng lặp tính toán thuần Python. p=2 có còn giúp không?** Có, nếu container có ít nhất 2 core rảnh, vì hai slot là hai process Python. Nếu chỉ có 1 core thì gần như không.

[Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/concepts/flink-architecture/#task-slots-and-resources) · [Jobs and Scheduling](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/internals/job_scheduling/) · [Configuration](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/config/) · [Bài 04 · Chaining và shuffle](../04-chaining-shuffle/README.md)

## Kết thúc lab

```bash
docker compose down
```
