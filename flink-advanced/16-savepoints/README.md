# 16 · Savepoint, rescale và operator UID

Bài này dừng job parallelism 1, tạo savepoint và submit job mới parallelism 2. Sau đó đổi một operator UID để tái hiện lỗi restore. Mục tiêu là biết **đường dẫn snapshot**, **operator nào sở hữu state** và **state được phân lại ra sao khi đổi parallelism**. [Mã RecoveryJob](../_shared/src/main/java/learn/flink/advanced/RecoveryJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Tạo savepoint bằng `stop` và restore job mới từ savepoint.
- Đổi parallelism khi restore và giải thích key group được chia lại thế nào.
- Hiểu vai trò của operator UID và tái hiện lỗi restore khi đổi UID.

## State đi đâu khi số subtask thay đổi?

`keyBy` ánh xạ key vào một **key group**. `env.setMaxParallelism(128)` cố định 128 key groups cho keyed state. Khi p=1, một subtask nắm toàn bộ nhóm. Khi p=2, mỗi subtask nắm một dải nhóm. Savepoint chứa state có thể khôi phục vào các subtask mới theo phân vùng đó. Cách phân này phụ thuộc vào cách chia key groups. Một split còn lại từ lần trước vẫn có thể được một source reader xử lý.

```mermaid
flowchart TD
    A["Job cũ p bằng 1"] --> B["Savepoint chứa 128 key groups"]
    B --> C{"Tìm operator UID tương ứng"}
    C -->|Khớp UID| R["Phân lại key groups cho p bằng 2"]
    C -->|Thiếu UID cũ| E["Restore báo state chưa ánh xạ"]
    R --> U["Subtask 0 giữ nhóm 0 đến 63"]
    R --> V["Subtask 1 giữ nhóm 64 đến 127"]
```

| Thông tin | Giá trị trong lab | Vai trò |
| --- | --- | --- |
| Operator UID lưu source | `sequence` | Gắn tiến độ source vào operator mới tương ứng |
| Operator UID lưu bộ đếm | `count-per-device` | Gắn keyed state vào phép đếm |
| State descriptor | `readings-per-device`, kiểu `Long` | Tên và kiểu để đọc state trong operator đã được ánh xạ |
| Parallelism | `1 → 2` | Đổi số subtask thực thi |
| Max parallelism | `128` | Giữ không gian key groups dùng để phân state |

JobID mới phục vụ lần submit mới. Operator UID dùng để gắn state trong snapshot với operator qua hai lần submit. Kể cả UID khớp, schema và serializer của state vẫn phải tương thích. [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/) · [Upgrading Applications](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/upgrading/)

## Job này trên runtime

| Lần chạy | Vertex | Subtask | Slot |
| --- | --- | ---: | ---: |
| Trước savepoint, p=1 | `Source: Sequence source` và `Count per device -> Sink: Print to Std. Out` | 2 | 1 |
| Sau restore, p=2 | Như trên | 4 | 2 |

Operator UID gắn với **operator**, không gắn với vertex hay subtask. Savepoint lưu state theo UID. Khi restore, Flink tìm operator có cùng UID trong job mới, rồi chia lại 128 key group của operator đó cho các subtask mới.

## Thực hành

```bash
cd flink-advanced/16-savepoints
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

## Kiểm tra lần restore tốt và lần restore hỏng

- **Lần tốt:** Mở JobID mới, kiểm tra parallelism 2, xem đường dẫn **Restored** và log có cả `subtask=0` lẫn `subtask=1` ở keyed operator. Với `bike-0 input=48`, count 7 tiếp tục đúng dù key có thể chuyển sang subtask khác.
- **Lần hỏng:** Đổi `--state-uid` để bỏ liên kết với `count-per-device` trong snapshot. CLI hoặc tab **Exceptions** cần báo lỗi ánh xạ state. Savepoint cũ vẫn là mốc để nộp lại code tương thích.
- **Nếu lỗi đọc đường dẫn:** Mở URI do `flink stop` trả về và đối chiếu volume mount. Trong Docker lab, URI `file:/flink-state/...` được giải quyết bên trong các Flink containers. Trong cluster phân tán, filesystem cho savepoint phải truy cập được từ các Flink process.

**Tự kiểm tra.** Cần giữ cả JobID cũ để restore không? Cần đúng URI và job graph tương thích. Savepoint còn phải gắn đúng operator state qua UID, còn JobID của lần deploy mới có thể khác. [Bài 15 · Checkpoint](../15-checkpoints/README.md)

## Kết thúc lab

```bash
docker compose down
```
