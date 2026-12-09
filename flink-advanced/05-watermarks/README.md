# 05 · Event time và watermark

Đọc [EventTimeJob.java](../_shared/src/main/java/learn/flink/advanced/EventTimeJob.java). Cùng một dãy event time `1000, 4000, 12500, 7000, 18000, 8000` được đọc theo thứ tự đến. Generator phát watermark ngay sau từng record dựa trên `maxTimestamp - delayMs - 1`. Probe in watermark đang có tại lúc record đi qua, trước watermark do chính record đó tạo ra. [Generating Watermarks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký. Chạy từng job với parallelism 1 để giữ thứ tự mẫu. Đợi job `FINISHED` trước khi chạy lệnh tiếp theo.

```bash
bash ../_shared/flink-job.sh run EventTimeJob 1 --demo watermarks --out-of-order-ms 2000
bash ../_shared/flink-job.sh run EventTimeJob 1 --demo watermarks --out-of-order-ms 6000
docker compose logs taskmanager | grep 'watermark>'
```

| Event đến | Watermark trước event với delay 2.000 ms | Với delay 6.000 ms |
| --- | ---: | ---: |
| 4.000 | -1.001 | -5.001 |
| 7.000 | 10.499 | 6.499 |
| 8.000 | 15.999 | 11.999 |

Khi delay là 6.000 ms, timestamp 7.000 vẫn lớn hơn watermark 6.499 tại thời điểm event đó tới. So sánh này giúp diễn giải thời điểm window đóng ở bài kế tiếp. Watermark downstream với nhiều kênh chịu ảnh hưởng của kênh đang hoạt động chậm nhất. Với nguồn live, thử dùng `forBoundedOutOfOrderness(...).withIdleness(...)` để xử lý partition im lặng và xem tác động tới độ trễ.

```bash
docker compose down
```
