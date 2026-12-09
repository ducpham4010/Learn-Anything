# 02 · flatMap

Đọc [FlatMapJob.java](../_shared/src/main/java/learn/flink/advanced/FlatMapJob.java). Input là ba Kafka value mô phỏng. Một batch chứa hai device ID, một batch rỗng, một batch có một token trắng. `Collector.collect()` phát từng device ID riêng. [DataStream Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký trong [Flink UI](http://localhost:8081), submit job rồi đợi `FINISHED`.

```bash
bash ../_shared/flink-job.sh run FlatMapJob 1
docker compose logs taskmanager | grep 'device>'
```

| Đầu vào | Số lần gọi collector |
| --- | ---: |
| `bike-01\|bike-02` | 2 |
| Chuỗi rỗng | 0 |
| ` bike-03 \| \|bike-04 ` | 2 |

**Tự làm.** Thay `flatMap` bằng `map` trả `List<String>` cho mỗi batch. Xem log và trả lời có bao nhiêu record đi tới sink. Đáp án là ba record kiểu list, trong khi job gốc phát bốn record kiểu string.

```bash
docker compose down
```
