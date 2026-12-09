# 03 · filter

Đọc [FilterJob.java](../_shared/src/main/java/learn/flink/advanced/FilterJob.java). Hai nhánh kiểm tra cùng một `DataStream<Integer>` để thấy phần được giữ và phần bị loại. Mỗi nhánh giữ nguyên record đáp ứng predicate. [DataStream Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ worker xuất hiện trong [Flink UI](http://localhost:8081). Đợi lần chạy trước `FINISHED` rồi submit lần tiếp theo.

```bash
bash ../_shared/flink-job.sh run FilterJob 1 --min 0 --max 200
bash ../_shared/flink-job.sh run FilterJob 1 --min 1 --max 180
docker compose logs taskmanager | grep -E 'accepted>|rejected>'
```

| Khoảng hợp lệ | Accepted | Rejected |
| --- | --- | --- |
| 0–200 | 10, 0, 200 | -1, 201 |
| 1–180 | 10 | -1, 0, 200, 201 |

**Tự làm.** Gửi `--min 200 --max 0`. CLI trả lỗi trước khi job graph được nộp. Nếu muốn gắn lý do loại trên từng record trong cùng một lượt xử lý, thử chuyển sang `ProcessFunction` với side output. Bài window áp dụng side output để xuất event muộn.

```bash
docker compose down
```
