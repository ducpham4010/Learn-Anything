# 14 · reduce và rolling aggregation

Đọc [ReduceJob.java](../_shared/src/main/java/learn/flink/advanced/ReduceJob.java). `keyBy` tách state theo thiết bị. `reduce` nhận kết quả trước đó và record mới, trả cùng kiểu `Tuple2<String, Integer>`. Với keyed stream không có window, mỗi reading phát một kết quả lũy kế. Reading đầu mỗi key tự trở thành giá trị ban đầu. [DataStream Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi TaskManager đăng ký. Chạy từng job ở parallelism 1 và đợi `FINISHED` giữa hai lần.

```bash
bash ../_shared/flink-job.sh run ReduceJob 1 --mode sum
bash ../_shared/flink-job.sh run ReduceJob 1 --mode max
docker compose logs taskmanager | grep -E 'sum>|max>'
```

| Key | Các reading | Rolling sum | Rolling max |
| --- | --- | --- | --- |
| `bike-01` | 10, 2, 18 | 10, 12, 30 | 10, 10, 18 |
| `bike-02` | 7, 6 | 7, 13 | 7, 7 |

**Tự thử.** Đổi parallelism lên 2 và đối chiếu từng key. Record giữa hai keys có thể xen kẽ theo thứ tự khác khi chúng tới những subtask khác nhau. Nếu muốn tính trung bình theo window, cần lưu cả số lượng và tổng trong accumulator như [bài 06](../06-windows/README.md).

```bash
docker compose down
```
