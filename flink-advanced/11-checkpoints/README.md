# 11 · Checkpoint và recovery tự động

Đọc [RecoveryJob.java](../_shared/src/main/java/learn/flink/advanced/RecoveryJob.java). Sequence source phát số, `keyBy` đưa số về tám keys và mỗi key giữ số đếm trong `ValueState`. Job bật periodic checkpoint và fixed-delay restart. Snapshot chứa cả tiến độ nguồn và state của operator. Trong Compose, hai loại Flink process cùng mount volume lưu snapshot. [Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) · [Checkpoint Storage](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/checkpoints/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký rồi submit với parallelism 1 để dễ đọc thứ tự. Ghi JobID.

```bash
bash ../_shared/flink-job.sh run RecoveryJob 1 --rate 8 --checkpoint-ms 5000
docker compose logs --tail 20 taskmanager
```

Chờ thấy `bike-0` có `count` lớn hơn 1. Trigger một checkpoint và đối chiếu **Checkpoints → History** trong [Flink UI](http://localhost:8081). Lưu ID và thời điểm checkpoint hoàn thành.

```bash
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-job.sh checkpoint "$JOB_ID"
curl -fsS "http://localhost:8081/jobs/$JOB_ID/checkpoints"
```

## Làm worker ngừng chạy rồi lên lại

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker compose restart taskmanager
```

Đợi **cùng JobID** về trạng thái **RUNNING**, rồi mở **Checkpoints → Restored** hoặc gọi REST như trên. REST trả `latest.restored` với thông tin checkpoint đã dùng. Dùng log sau restart để kiểm tra source và state tiếp tục từ mốc snapshot.

```bash
docker compose logs --since "$FROM" taskmanager | grep 'key=bike-0'
```

Ví dụ `key=bike-0 input=48 count=7` nhất quán vì key này nhận các số 0, 8, 16, 24, 32, 40, 48. Công thức cho mọi record là `count = floor(input / 8) + 1`. So ID trước và sau restart để nhận ra job đã được phục hồi thay vì submit lại.

**Tự thử.** Chạy lại từ đầu với `--checkpoint-ms 10000`. Sau khi hoàn thành một checkpoint, cho vài record mới đi qua rồi restart worker trước checkpoint kế tiếp. Những records sau snapshot có thể xuất hiện lại trong log. Print sink ghi stdout, nên tính chất exactly-once của checkpoint state không áp dụng lên stdout. Với job nhiều đầu vào, xem thêm alignment time và thử unaligned checkpoints nếu backpressure làm barrier chờ lâu.

```bash
bash ../_shared/flink-job.sh cancel "$JOB_ID"
docker compose down
```
