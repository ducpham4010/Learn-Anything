# 08 · Operator chaining và shuffle

Đọc [ChainingJob.java](../_shared/src/main/java/learn/flink/advanced/ChainingJob.java). Cả ba job chạy parallelism 2, dùng hai slots trên một TaskManager. Hai map operators ghi lại chỉ số subtask để thấy record đi đâu. [Operator Chaining](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#task-chaining-and-resource-groups)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi UI có hai slots. Submit từng dòng và chờ **FINISHED** trước khi submit job kế tiếp.

```bash
bash ../_shared/flink-job.sh run ChainingJob 2 --mode chained
bash ../_shared/flink-job.sh run ChainingJob 2 --mode unchained
bash ../_shared/flink-job.sh run ChainingJob 2 --mode shuffle
docker compose logs taskmanager | grep 'destination='
```

| Chế độ | Graph và log cần đối chiếu |
| --- | --- |
| `chained` | Các map có thể ở chung vertex với bước liền kề. `origin` bằng `destination` |
| `unchained` | Từng bước thành vertex riêng. Edge vẫn forward, nên `origin` bằng `destination` |
| `shuffle` | `rebalance()` tạo ranh giới giữa hai map. Một số dòng có `origin` khác `destination` |

Operator chaining ghép công việc vào cùng một task thread. Slot sharing cho phép nhiều task cùng nằm trong một slot. Khi disable chaining, các task tách riêng vẫn có thể dùng hai slot nếu chúng cùng group.

**Tự làm.** Thay `rebalance()` bằng `keyBy(...)` trên một key lấy từ label. Giải thích vì sao `rebalance` phân phối vòng tròn còn `keyBy` giữ tính nhất quán theo khóa.

```bash
docker compose down
```
