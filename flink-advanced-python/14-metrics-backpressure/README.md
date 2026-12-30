# 14 · Metrics, backpressure và bundle

Job cố phát 200 record mỗi giây, mỗi record khoảng 8 KiB. Một map ở downstream chờ 20 ms mỗi record, nên một subtask xử lý tối đa khoảng 50 record/giây. Bài này chỉ ra cách tìm **bước gây nghẽn** bằng số liệu, rồi đo hai yếu tố riêng của PyFlink: **kích thước bundle** và **execution mode**. [Mã backpressure.py](../_shared/jobs/backpressure.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Đọc `busyTimeMsPerSecond`, `backPressuredTimeMsPerSecond`, `idleTimeMsPerSecond` để tìm bước gây nghẽn.
- Đăng ký một custom metric trong Python và đọc nó qua Prometheus.
- Giải thích vì sao bundle lớn làm tăng thông lượng nhưng khiến job trông như bị treo.

## Backpressure truyền ngược ra sao?

Source và map nằm ở hai task nhờ `start_new_chain()`. Downstream tiêu thụ chậm làm buffer giữa hai task đầy dần. Khi hết chỗ ghi, upstream phải giảm tốc.

```mermaid
flowchart TD
    S["Source và Paced payload: muốn phát 200 record/giây"] --> B["Buffer giữa hai task"]
    B --> M["Simulated I/O: chờ 20 ms mỗi record"]
    M --> D["Discard result"]
    M -.->|Rút dữ liệu chậm| F["Buffer đầy dần"]
    F -.->|Hết chỗ ghi| P["Task source bị backpressure"]
    P -.->|Giảm tốc phát| S
```

| Metric | Cách diễn giải |
| --- | --- |
| `backPressuredTimeMsPerSecond` | Số ms mỗi giây task phải chờ vì downstream nhận chậm |
| `busyTimeMsPerSecond` | Số ms mỗi giây task đang xử lý, kể cả thời gian chờ Python và `sleep` |
| `idleTimeMsPerSecond` | Số ms mỗi giây task chờ input |
| `lab_processed` | Counter do `SlowWork` tự đăng ký, tăng sau mỗi record |

Ba metric thời gian thường cộng xấp xỉ 1.000 ms mỗi giây. **Bước nghẽn là bước có busy cao mà backpressure thấp.** Các bước phía trước nó có backpressure cao. [Monitoring Back Pressure](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/monitoring/back_pressure/) · [Metrics trong PyFlink](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/metrics.html)

## Bundle: nhịp trao đổi giữa JVM và Python

JVM không gửi từng record rồi chờ. Nó gom một **bundle**, gửi sang Python, rồi chờ Python xử lý hết bundle đó. Bundle đóng khi đủ `python.fn-execution.bundle.size` record (mặc định 1000) hoặc quá `python.fn-execution.bundle.time` ms (mặc định 1000).

Giới hạn thời gian chỉ quyết định lúc **ngừng nhận thêm**. Những record đã nhận vẫn phải xử lý xong. Với map 20 ms mỗi record, một bundle 1000 record cần khoảng 20 giây, và trong lúc đó checkpoint cũng phải chờ. Job này mặc định `--bundle 10`.

## Job này trên runtime

```text
Source: Numbers -> Paced payload  --FORWARD-->  Simulated I/O -> Discard result: Writer
```

Với p=1, job có 2 vertex, 2 subtask, 1 slot và **một** Python worker chạy cả `Paced payload` lẫn `Simulated I/O`. PyFlink không có lớp bọc cho `DiscardingSink`, nên code tạo đối tượng Java đó qua Py4J.

## Thực hành

```bash
cd flink-advanced-python/14-metrics-backpressure
docker compose build jobmanager
docker compose up -d --no-build
```

Khai báo hai hàm đo. `rate` lấy hai mẫu của counter cách nhau 20 giây. `pressure` đọc ba metric thời gian của mỗi vertex:

```bash
rate() {
  local addr before after
  addr=$(docker compose port taskmanager 9249)
  count() { curl -fsS "http://$addr/metrics" | awk '/^flink_taskmanager_job_task_operator_lab_processed\{/ {s += $NF} END {printf "%d", s}'; }
  before=$(count); sleep 20; after=$(count)
  echo "$before -> $after: $(( (after - before) / 20 )) record/giây"
}

pressure() {
  curl -fsS "http://localhost:8081/jobs/$1" | jq -r '.vertices[] | "\(.id) \(.name)"' | while read -r id name; do
    echo "$name"
    curl -fsS "http://localhost:8081/jobs/$1/vertices/$id/subtasks/metrics?get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond,idleTimeMsPerSecond&agg=avg" \
      | jq -r '.[] | "  \(.id) = \(.avg | round)"'
  done
}
```

### A. Đo trạng thái gốc

```bash
bash ../_shared/flink-job.sh run backpressure 1 --rate 200 --delay-ms 20
```

Đợi khoảng 30 giây để metrics ổn định rồi đo:

```bash
JOB_ID='thay-bang-job-id'
pressure "$JOB_ID"
rate
```

Lần gọi `pressure` đầu tiên có thể không in số nào vì JobManager chưa kịp thu thập metrics. Gọi lại sau vài giây. Tab **Back Pressure** của mỗi vertex trong UI hiển thị cùng thông tin.

### B. Đổi đúng một biến mỗi lần

Cancel job cũ trước mỗi lần chạy mới, đợi khoảng 30 giây rồi đo lại bằng hai hàm trên:

```bash
bash ../_shared/flink-job.sh cancel "$JOB_ID"
bash ../_shared/flink-job.sh run backpressure 1 --rate 200 --delay-ms 0
```

Lần lượt thử thêm `backpressure 2 --rate 200 --delay-ms 20`, `backpressure 1 --rate 200 --delay-ms 20 --bundle 1` và `backpressure 1 --rate 200 --delay-ms 20 --bundle 1000`.

| Lần chạy | Record/giây đo được | Điều cần thấy |
| --- | ---: | --- |
| p=1, 20 ms, bundle 10 | 43 | Vertex source backpressured khoảng 630 ms/giây, map busy khoảng 990 và không bị backpressure: **map là bước nghẽn** |
| p=1, **0 ms**, bundle 10 | 136 | Map rảnh khoảng 910 ms/giây, source busy 1.000: điểm nghẽn **chuyển về source** |
| **p=2**, 20 ms, bundle 10 | 86 | Hai map subtask, gần gấp đôi |
| p=1, 20 ms, **bundle 1** | 36 | Mỗi record một vòng gRPC nên chậm hơn |
| p=1, 20 ms, **bundle 1000** | 50 | Sát mức lý thuyết, nhưng counter đứng yên rồi nhảy 1.000 mỗi khoảng 20 giây |

Ở lần thứ hai, tốc độ vẫn dưới 200 dù map không ngủ. `Paced payload` ngủ 5 ms mỗi record, cộng thời gian tạo và chuyển 8 KiB qua gRPC, nên không giữ được nhịp 200. Bài học: bỏ một điểm nghẽn thì điểm nghẽn kế tiếp lộ ra.

Ở lần bundle 1000, tốc độ trung bình cao nhất nhưng output đến từng đợt. Nếu chỉ nhìn log trong 10 giây, job trông như bị treo dù không có lỗi. `rate` đo đúng vì cửa sổ 20 giây gần bằng thời gian một bundle. Cửa sổ ngắn hơn sẽ ra 0 hoặc một số rất lớn.

### C. Thông lượng tối đa và thread mode

Bỏ mọi `sleep` để chi phí JVM ↔ Python lộ ra, rồi so ba cấu hình. Nhớ cancel job trước đó mỗi lần:

```bash
bash ../_shared/flink-job.sh run backpressure 1 --rate 100000 --delay-ms 0 --bundle 1
bash ../_shared/flink-job.sh run backpressure 1 --rate 100000 --delay-ms 0 --bundle 1000
bash ../_shared/flink-job.sh run backpressure 1 --rate 100000 --delay-ms 0 --bundle 1000 --execution-mode thread
```

| Cấu hình | Record/giây đo được |
| --- | ---: |
| `process`, bundle 1 | 273 |
| `process`, bundle 1000 | 750 |
| `thread`, bundle 1000 | 968 |

Thread mode chạy hàm Python ngay trong JVM TaskManager, nên `bash ../_shared/flink-inspect.sh python` báo không có Python worker. Đổi lại, trong PyFlink 2.4.0, một số API của `RuntimeContext` bị lỗi ở thread mode, xem [Kiến trúc, mục Thread mode](../ARCHITECTURE.md#thread-mode). [Execution Mode](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/execution_mode.html)

Các con số trong bài lấy từ một lần chạy trên Docker Desktop, dùng để so các cấu hình với nhau. Một lần chạy khác lệch khoảng 1–7% về record/giây. Đừng dùng chúng để ước lượng production.

## Tự kiểm tra

1. **Cả source lẫn map đều backpressure cao thì xem đâu?** Đi tiếp về downstream tới bước đầu tiên có busy cao mà backpressure thấp.
2. **Map busy 1.000 ms/giây nhưng CPU của container thấp. Có mâu thuẫn không?** Không. Busy tính cả thời gian chờ `sleep`. Với I/O thật, giải pháp là tăng parallelism hoặc dùng async I/O, không phải thêm CPU.
3. **Job của bạn cần độ trễ dưới 100 ms. Bundle mặc định có hợp không?** Có thể không: record có thể nằm chờ tới 1 giây. Giảm `bundle.time` trước, rồi đo lại thông lượng.

## Kết thúc lab

```bash
docker compose down
```
