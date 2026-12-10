# 14 · Metrics và backpressure

Job cố phát 400 records/s, mỗi record khoảng 8 KiB. Một map ở downstream chờ 20 ms mỗi record, nên một subtask xử lý tối đa khoảng 50 records/s trong mô hình này. Bài thực hành chỉ ra cách tìm **bước gây nghẽn** thay vì kết luận từ vị trí đầu tiên có màu cảnh báo trong UI. [Mã BackpressureJob](../_shared/src/main/java/learn/flink/advanced/BackpressureJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Đọc `busyTimeMsPerSecond`, `backPressuredTimeMsPerSecond`, `idleTimeMsPerSecond` để tìm bước gây nghẽn.
- Đăng ký và đọc một custom metric qua REST và Prometheus.
- Đo tác động khi đổi đúng một biến: độ trễ hoặc parallelism.

## Backpressure truyền ngược ra sao?

Source và map nằm ở hai task nhờ `startNewChain()`. Downstream tiêu thụ chậm làm buffer giữa hai task dần đầy. Khi upstream hết chỗ ghi, nó phải giảm tốc dù khả năng phát theo cấu hình còn dư. Discard sink cuối chỉ bỏ record để độ trễ chủ yếu nằm ở map.

```mermaid
flowchart TD
    S["Source muốn phát 400 record mỗi giây"] --> B["Buffer giữa hai task"]
    B --> M["Map chờ 20 ms mỗi record"]
    M --> D["Discard sink"]
    M -.->|Rút dữ liệu chậm| F["Buffer dần đầy"]
    F -.->|Hết chỗ ghi| P["Source bị backpressure"]
    P -.->|Giảm tốc phát| S
```

| Metric | Cách diễn giải trong bài |
| --- | --- |
| `backPressuredTimeMsPerSecond` | Số ms mỗi giây task phải chờ vì downstream nhận chậm. Xem ở source |
| `busyTimeMsPerSecond` | Số ms mỗi giây task đang xử lý. Sleep trong map vẫn chiếm thời gian xử lý task |
| `idleTimeMsPerSecond` | Số ms mỗi giây task đang chờ input |
| `numRecordsOutPerSecond` | Throughput thực tế ở một task hoặc subtask, có thể thấp hơn source rate đặt trước |
| `lab_processed` | Counter do map đăng ký và tăng sau mỗi record. Đọc hiệu hai mẫu của cùng subtask trong cùng lần chạy |

Ba metric thời gian thường cộng xấp xỉ 1.000 ms/s khi có đủ mẫu. Counter tăng dần trong một lần chạy. Khi submit lại, ghi mẫu mới cho job đó. [Monitoring Back Pressure](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/monitoring/back_pressure/) · [Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/)

## Job này trên runtime

```text
Source: Rate-limited generator  --FORWARD-->  Simulated I/O -> Discard result: Writer
```

Source và map cùng parallelism, nối bằng edge forward, nên bình thường sẽ chain. `.startNewChain()` trên map cắt chain để có **hai vertex**. Nhờ vậy UI và REST báo metrics busy và backpressure riêng cho source và map, và record phải đi qua network buffer giữa hai task. Buffer đầy chính là cơ chế backpressure. Với p=1, job có 2 subtask và 1 slot. [Bài 04 · Cắt chain](../04-chaining-shuffle/README.md)

## Thực hành

```bash
cd flink-advanced/14-metrics-backpressure
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi TaskManager đăng ký, rồi chạy lần đầu với một subtask. Mở [Flink UI](http://localhost:8081) và chờ khoảng 15–30 giây để metrics ổn định.

```bash
bash ../_shared/flink-job.sh run BackpressureJob 1 --rate 400 --delay-ms 20
```

| Chỗ đo | Quan sát khi độ trễ 20 ms |
| --- | --- |
| Source, tab Back Pressure | Backpressure tăng vì output buffers bị giữ khi downstream chậm |
| Map, tab Back Pressure | `busyTimeMsPerSecond` cao do map dành phần lớn thời gian xử lý mỗi record |
| Map, throughput | Lý thuyết tối đa khoảng 50 records/s với một subtask ngủ 20 ms/record |
| Prometheus | `lab_processed` tăng theo số records đã qua map |

Đọc counter Prometheus theo TaskManager, lấy hai mẫu cách nhau 10 giây để ước tính tốc độ.

```bash
METRICS_ADDR=$(docker compose port taskmanager 9249)
curl -fsS "http://${METRICS_ADDR}/metrics" | grep 'lab_processed'
```

Có thể lấy chỉ số thô bằng Flink REST. Lấy JobID và source vertex ID từ job details rồi thay vào URL.

```bash
JOB_ID='thay-bang-job-id'
VERTEX_ID='thay-bang-source-vertex-id'
curl -fsS "http://localhost:8081/jobs/${JOB_ID}/vertices/${VERTEX_ID}/subtasks/0/metrics?get=backPressuredTimeMsPerSecond,busyTimeMsPerSecond,idleTimeMsPerSecond,numRecordsOutPerSecond"
```

## Đổi đúng một biến

Cancel job cũ rồi submit lại cùng parallelism và rate, đổi độ trễ về 0. Chờ metrics ổn định và so với lần đầu.

```bash
bash ../_shared/flink-job.sh cancel "$JOB_ID"
bash ../_shared/flink-job.sh run BackpressureJob 1 --rate 400 --delay-ms 0
```

Backpressure của source giảm và throughput tăng. Thử lại lần ba với `parallelism=2` và `--delay-ms 20`, so tổng throughput của cả hai map subtasks. Sleep mô phỏng I/O đồng bộ, nên high busy time trong thí nghiệm vẫn có thể đi với CPU usage thấp.

## Đọc ba lần chạy như một phép đo

| Lần chạy | Giữ cố định và thay đổi | Dấu hiệu cần xác nhận |
| --- | --- | --- |
| p=1, 20 ms | Baseline | Source bị chặn, map bận và counter tăng gần sức xử lý của một subtask |
| p=1, 0 ms | Chỉ bỏ sleep | Backpressure giảm, throughput tăng dù số slot và parallelism bằng baseline |
| p=2, 20 ms | Giữ delay, tăng p | Cộng tốc độ của hai map subtasks. Mức lý thuyết là khoảng 100 records/s nếu chia đều |

Ví dụ counter cùng một subtask từ 1.080 lên 1.570 trong 10 giây thì tốc độ trung bình khoảng 49 records/s. Nếu REST ban đầu trả danh sách rỗng, đợi metrics của task được thu thập và dùng vertex ID của **job hiện tại**. Để tìm vertex ID, mở `/jobs/<job-id>` và tìm mục `vertices` có tên `Rate-limited generator`. Nếu source backpressure cao và map busy cao, kiểm tra map trước. Nếu map cũng backpressure cao, đi tiếp về downstream. [Bài 03 · Parallelism](../03-slots-parallelism/README.md)

## Kết thúc lab

```bash
docker compose down
```
