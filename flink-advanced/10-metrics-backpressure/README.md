# 10 · Metrics và backpressure

Đọc [BackpressureJob.java](../_shared/src/main/java/learn/flink/advanced/BackpressureJob.java). Một generator cố phát 400 records/s, mỗi record khoảng 8 KiB. Map ghi counter `lab_processed` sau khi mô phỏng một lời gọi I/O mất 20 ms. Source và map chạy ở hai task riêng để dễ đọc metrics. [Monitoring Back Pressure](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/monitoring/back_pressure/) · [Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/)

```bash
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

```bash
docker compose down
```
