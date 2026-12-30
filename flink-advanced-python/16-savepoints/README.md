# 16 · Savepoint, rescale và operator UID

Bài này dừng job parallelism 1 bằng một savepoint và submit job mới parallelism 2 từ savepoint đó. Sau đó bạn đổi một operator UID để tái hiện lỗi restore. Mục tiêu là biết **đường dẫn snapshot**, **operator nào sở hữu state** và **state được chia lại ra sao khi đổi parallelism**. [Mã recovery.py](../_shared/jobs/recovery.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Tạo savepoint bằng `stop` và restore job mới từ savepoint.
- Đổi parallelism khi restore và giải thích key group được chia lại thế nào.
- Hiểu vai trò của operator UID và tái hiện lỗi restore khi đổi UID.

**Nên làm trước:** [Bài 15 · Checkpoint](../15-checkpoints/README.md).

## State đi đâu khi số subtask thay đổi?

`key_by` băm key vào một **key group**. `env.set_max_parallelism(128)` cố định 128 key group. Khi p=1, một subtask giữ cả 128 nhóm. Khi p=2, mỗi subtask giữ một nửa. Flink chuyển nguyên key group sang subtask mới, nên không cần tính lại state.

```mermaid
flowchart TD
    A["Job cũ, p=1"] --> B["Savepoint chứa 128 key group"]
    B --> C{"Job mới có operator cùng UID?"}
    C -->|Có| R["Chia lại key group cho p=2"]
    C -->|Không| E["Restore báo Cannot map state"]
    R --> U["Subtask 0 giữ nhóm 0 đến 63"]
    R --> V["Subtask 1 giữ nhóm 64 đến 127"]
```

```python
(env.from_source(...).uid("sequence")
    .map(pace(env, args.rate), ...).uid("pace")
    .key_by(...)
    .process(CountReadings(), ...).uid(args.state_uid)      # mặc định "count-per-device"
    .print("recovery").uid("recovery-output"))
```

| Thông tin | Giá trị trong lab | Vai trò |
| --- | --- | --- |
| UID của source | `sequence` | Gắn vị trí đọc với source của job mới |
| UID của bộ đếm | `count-per-device` | Gắn keyed state với phép đếm |
| State descriptor | `readings-per-device`, `Types.LONG()` | Tên và kiểu để đọc state |
| Max parallelism | `128` | Giữ nguyên số key group. Thử đổi thành 64 thì restore báo `Max parallelism mismatch` |

**UID và Python chaining.** Nếu không đặt UID, Flink tự sinh từ cấu trúc đồ thị, và sửa code có thể làm UID đổi. Hãy đặt `.uid(...)` cho mọi operator có state trước lần deploy đầu tiên. [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/state/savepoints/) · [Upgrading Applications](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/upgrading/)

## Job này trên runtime

| Lần chạy | Vertex | Subtask | Slot | Python worker |
| --- | --- | ---: | ---: | ---: |
| Trước savepoint, p=1 | `Source: Sequence source -> Pace, _stream_key_by_map_operator` và `Count per device -> Sink: Print to Std. Out` | 2 | 1 | 1 |
| Sau restore, p=2 | Như trên | 4 | 2 | 2 |

## Thực hành

### A. Dừng job bằng savepoint

```bash
cd flink-advanced-python/16-savepoints
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi hai slot trống. Chạy với parallelism 1 và chờ có số đếm lớn hơn 1 trong log:

```bash
bash ../_shared/flink-job.sh run recovery 1 --rate 8
docker compose logs --tail 20 taskmanager
```

Lệnh `stop` tạo savepoint rồi kết thúc job. Lệnh cuối lấy record cuối cùng đã in, để so với lần restore:

```bash
OLD_JOB_ID='thay-bang-job-id-cu'
bash ../_shared/flink-job.sh stop --type canonical --savepointPath file:///flink-state/savepoints "$OLD_JOB_ID"
docker compose logs taskmanager | grep 'input=' | tail -1
```

Chép đường dẫn từ dòng `Savepoint completed. Path:`. `canonical` là định dạng chung cho mọi state backend. Nếu thêm `--drain`, Flink phát watermark cuối trước khi dừng và đóng mọi event-time window. Chỉ dùng khi bạn không định chạy tiếp.

### B. Restore với parallelism 2

```bash
SAVEPOINT='file:/flink-state/savepoints/thay-bang-savepoint-thuc-te'
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker compose exec -T jobmanager flink run -d -s "$SAVEPOINT" -p 2 \
  -py /jobs/recovery.py --rate 8
```

Đợi khoảng 15 giây, rồi kiểm tra:

```bash
docker compose logs --since "$FROM" taskmanager | grep 'input=' | head -10
docker compose logs --since "$FROM" taskmanager | grep -oE 'key=bike-[0-9]+|subtask=[0-9]+' | paste - - | sort -u
docker compose logs --since "$FROM" taskmanager | grep -oE 'input=[0-9]+ count=[0-9]+' | \
  awk -F'[= ]' '$4 != int($2 / 8) + 1 {bad++} END {print bad + 0}'
```

Trong lần chạy tham chiếu, job cũ dừng ở `input=97 count=13`. Job mới tiếp tục từ `input=98 count=13`, không bỏ sót, không lặp, không đếm lại từ 1. Phép kiểm tra in `0` dòng sai. Lệnh giữa cho thấy mỗi key chỉ ở một subtask:

| Subtask | Key |
| --- | --- |
| 0 | `bike-1`, `bike-2`, `bike-4` |
| 1 | `bike-0`, `bike-3`, `bike-5`, `bike-6`, `bike-7` |

Tab **Checkpoints** của job mới có đường dẫn savepoint ở phần **Latest Restore**.

**Vì sao log chạy chậm hơn trước?** Nhịp còn khoảng 4 record/giây. Savepoint chỉ có **một** split của source, nên sau khi restore, một source subtask đọc split đó còn subtask kia rảnh. Mỗi subtask `Pace` giữ nửa nhịp. Keyed state được chia lại theo key group, còn split của source này thì không tự chia đôi.

### C. Đổi UID của operator có state

Cancel job vừa restore để giải phóng slot. Dùng lại **cùng savepoint**, chỉ đổi UID:

```bash
NEW_JOB_ID='thay-bang-job-id-moi'
bash ../_shared/flink-job.sh cancel "$NEW_JOB_ID"
docker compose exec -T jobmanager flink run -d -s "$SAVEPOINT" -p 2 \
  -py /jobs/recovery.py --rate 8 --state-uid count-per-device-v2
```

Lệnh báo lỗi ngay trong terminal và UI có một job FAILED. Traceback Python chỉ nói `env.execute(...)` thất bại. Nguyên nhân nằm ở dòng `Caused by` cuối cùng:

```text
Caused by: java.lang.IllegalStateException: Failed to rollback to checkpoint/savepoint file:/flink-state/savepoints/... Cannot map checkpoint/savepoint state for operator ... to the new program, because the operator is not available in the new program.
```

Flink từ chối để bạn không vô tình mất state. Tùy chọn `--allowNonRestoredState` (`-n`) cho phép bỏ phần state không ánh xạ được. Trong lần thử với `-n`, job chạy bình thường nhưng in `input=98 count=1`: source chạy tiếp từ savepoint còn bộ đếm về 0, tức kết quả sai mà không có lỗi nào. Chỉ dùng khi bạn cố ý xóa operator đó.

Chạy lại lệnh restore ở bước B với UID cũ để xác nhận savepoint vẫn dùng được.

## Khi restore không như dự đoán

- **Lỗi không đọc được đường dẫn.** URI `file:/flink-state/...` được đọc bên trong container. Kiểm tra bằng `docker compose exec -T jobmanager ls /flink-state/savepoints`. Trong cluster nhiều máy, savepoint phải nằm trên storage mà mọi máy đọc được.
- **UID đúng nhưng vẫn lỗi.** Kiểm tra kiểu trong `ValueStateDescriptor` có đổi không, và max parallelism có đổi không.
- **`NoResourceAvailableException`.** Job cũ còn giữ slot. Cancel trước khi submit.

**Tự kiểm tra.** Cần giữ JobID cũ để restore không? Không. Chỉ cần đường dẫn savepoint và một đồ thị có UID, kiểu state tương thích. JobID của lần submit mới luôn khác.

## Kết thúc lab

```bash
bash ../_shared/flink-job.sh list
JOB_ID='thay-bang-job-id-dang-chay'
bash ../_shared/flink-job.sh cancel "$JOB_ID"
docker compose down
```

Savepoint nằm trong volume `flink-state` và được giữ lại. `docker compose down -v` xóa chúng.
