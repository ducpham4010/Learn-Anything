# 12 · Savepoint, rescale và operator UID

Dùng cùng [RecoveryJob.java](../_shared/src/main/java/learn/flink/advanced/RecoveryJob.java) để thực hành vận hành có chủ đích. Lab giữ max parallelism 128, dùng UID cho source, keyed operator và sink. Tên `readings-per-device` và kiểu `Long` của state giữ cố định giữa các lần restore. [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/) · [Flink CLI](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/cli/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi hai slots khả dụng. Khởi đầu bằng parallelism 1 và chờ có số đếm lớn hơn 1 trong task log.

```bash
bash ../_shared/flink-job.sh run RecoveryJob 1 --rate 8
docker compose logs --tail 20 taskmanager
```

## Stop và restore ở parallelism 2

Dùng JobID của lần chạy đầu. Lệnh in đường dẫn savepoint và kết thúc job cũ. Thao tác này để job resume streaming tiếp. Với luồng muốn flush event-time windows lúc kết thúc hẳn, xem tác động của `--drain` trước khi dùng.

```bash
OLD_JOB_ID='thay-bang-job-id-cu'
bash ../_shared/flink-job.sh stop --type canonical --savepointPath file:///flink-state/savepoints "$OLD_JOB_ID"
```

Chép URI từ dòng `Savepoint completed. Path:`. Nộp lại với cùng class và parallelism 2.

```bash
SAVEPOINT='file:/flink-state/savepoints/thay-bang-savepoint-thuc-te'
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker compose exec -T jobmanager flink run -d -s "$SAVEPOINT" -p 2 \
  -c learn.flink.advanced.RecoveryJob /opt/flink/usrlib/flink-advanced-labs.jar --rate 8
```

Trong UI, kiểm tra JobID mới, parallelism 2 và savepoint path ở phần **Restored**. Xem log có `subtask=0` và `subtask=1`. Cùng một key chỉ xuất hiện trên một keyed subtask. Sau rescale, `count = floor(input / 8) + 1` vẫn đúng. Việc source có hai subtasks tạo năng lực xử lý hai splits. Split còn lại từ snapshot có thể tiếp tục ở một reader trong nguồn sequence của lab.

```bash
docker compose logs --since "$FROM" taskmanager | grep 'input='
```

## Cố ý đổi UID của keyed operator

Cancel job vừa restore trước khi thử lỗi để giải phóng slot. Dùng lại **cùng savepoint** và đổi UID từ `count-per-device` sang `count-per-device-v2`.

```bash
NEW_JOB_ID='thay-bang-job-id-moi'
bash ../_shared/flink-job.sh cancel "$NEW_JOB_ID"
docker compose exec -T jobmanager flink run -d -s "$SAVEPOINT" -p 2 \
  -c learn.flink.advanced.RecoveryJob /opt/flink/usrlib/flink-advanced-labs.jar \
  --state-uid count-per-device-v2
```

Restore thất bại khi Flink không ánh xạ được keyed state từ snapshot tới operator có UID mới. Xem stderr hoặc tab **Exceptions**. Chạy lại câu lệnh restore với UID cũ để xác nhận snapshot vẫn dùng được. Nếu cả đường dẫn và UID đều đúng mà nâng cấp vẫn gặp lỗi, kiểm tra schema và serializer compatibility của state. [Upgrading Applications](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/upgrading/)

```bash
docker compose down
```
