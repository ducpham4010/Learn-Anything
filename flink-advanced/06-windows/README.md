# 06 · Window, aggregate và late data

Đọc nhánh `windows` của [EventTimeJob.java](../_shared/src/main/java/learn/flink/advanced/EventTimeJob.java). Job dùng tumbling window 10.000 ms, `AggregateFunction` giữ cặp `count, sum` và `ProcessWindowFunction` bổ sung key và biên cửa sổ. [DataStream Windows](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký rồi chạy hai job lần lượt, đợi `FINISHED` giữa hai lần.

```bash
bash ../_shared/flink-job.sh run EventTimeJob 1 --demo windows --lateness-ms 0
bash ../_shared/flink-job.sh run EventTimeJob 1 --demo windows --lateness-ms 5000
docker compose logs taskmanager | grep -E 'window>|too-late>'
```

| Quan sát trong window `[0,10000)` | Allowed lateness 0 | Allowed lateness 5.000 ms |
| --- | --- | --- |
| Event 12.500 đến và watermark thành 10.499 | Kết quả đầu `count=2 sum=30 avg=15.0` | Cùng kết quả đầu |
| Event 7.000 đến sau lần phát đầu | Side output `too-late` | Phát lại `count=3 sum=60 avg=20.0` |
| Event 8.000 đến sau watermark 15.999 | Side output `too-late` | Side output `too-late` vì state window đã được dọn |

Nguồn mẫu bounded phát watermark cuối khi kết thúc nên window thứ hai cũng xuất hiện. Thử dedup hoặc upsert kết quả trong sink theo `(deviceId, windowStart)` khi hệ thống cần một hàng kết quả cho mỗi cửa sổ và cho phép cập nhật muộn.

```bash
docker compose down
```
