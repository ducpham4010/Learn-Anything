# 15 · Checkpoint và recovery tự động

Job liên tục đếm reading của tám xe. Bạn sẽ cho TaskManager dừng giữa chừng, rồi chỉ giết Python worker, và dùng JobID, metadata checkpoint cùng số đếm để xác nhận source lẫn state phục hồi về cùng một mốc. [Mã recovery.py](../_shared/jobs/recovery.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích checkpoint lưu gì: vị trí source và state của operator tại cùng một ranh giới.
- Làm TaskManager hoặc Python worker chết và xác nhận job tự phục hồi từ checkpoint.
- Phân biệt restart strategy (khi nào thử lại) với checkpoint (lấy lại state ở mốc nào).

## Checkpoint lưu gì và tái lập job thế nào?

Checkpoint là snapshot nhất quán của tiến độ source và state của các operator tại một ranh giới logic. JobManager yêu cầu source chèn **barrier** vào luồng record. Khi barrier đi qua một operator, operator đó lưu state của mình. Checkpoint hoàn tất khi mọi task đã xác nhận.

```mermaid
sequenceDiagram
    participant J as JobManager
    participant S as Task source và Pace
    participant O as Task Count per device
    participant V as /flink-state
    J->>S: Trigger checkpoint n
    S->>V: Lưu vị trí đọc của source
    S->>O: Barrier n đi sau các record trước nó
    O->>O: Chờ Python xử lý xong bundle đang dở
    O->>V: Lưu ValueState của mọi key
    S-->>J: Xác nhận
    O-->>J: Xác nhận
    Note over J: Checkpoint n COMPLETED
    J->>S: Khi restart, nạp lại vị trí từ n
    J->>O: Nạp lại state từ n
```

**Phần riêng của PyFlink** là dòng "chờ Python xử lý xong bundle". Barrier không vượt qua được bundle đang xử lý dở. Trong một lần thử với bundle mặc định 1000 và nhịp 8 record/giây, checkpoint thứ hai đứng ở `IN_PROGRESS` hơn 30 giây. Vì vậy job đặt `python.fn-execution.bundle.size` là 1.

| Cấu hình trong `recovery.py` | Trả lời câu hỏi |
| --- | --- |
| `env.enable_checkpointing(args.checkpoint_ms)` | Bao lâu chụp một snapshot |
| `restart-strategy.type: fixed-delay`, `attempts: 10`, `delay: 2 s` | Lỗi thì có thử lại không, mấy lần, cách nhau bao lâu |
| `execution.checkpointing.dir` trong [`services.yaml`](../_shared/services.yaml) | Lưu snapshot ở đâu. JobManager và TaskManager đều mount `/flink-state` |

[Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/fault-tolerance/checkpointing/) · [Checkpoints](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/ops/state/checkpoints/)

## Job này trên runtime

```text
Source: Sequence source -> Pace, _stream_key_by_map_operator  --HASH-->  Count per device -> Sink: Print to Std. Out
```

Với p=1, job có 2 vertex, 2 subtask, 1 slot và 1 Python worker. Số `n` thuộc xe `bike-<n % 8>`, nên mọi dòng log đúng phải thỏa **`count = input // 8 + 1`**. Ví dụ `input=48` là reading thứ 7 của `bike-0`: 0, 8, 16, 24, 32, 40, 48. Bạn sẽ dùng công thức này để kiểm tra sau mỗi lần phục hồi.

## Thực hành

### A. Chạy job và xem checkpoint

```bash
cd flink-advanced-python/15-checkpoints
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký rồi submit với parallelism 1:

```bash
bash ../_shared/flink-job.sh run recovery 1 --rate 8 --checkpoint-ms 5000
docker compose logs --tail 20 taskmanager
```

Chờ thấy `bike-0` có `count` lớn hơn 1. Trigger một checkpoint và xem tab **Checkpoints → History** trong [Flink UI](http://localhost:8081):

```bash
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-job.sh checkpoint "$JOB_ID"
curl -fsS "http://localhost:8081/jobs/$JOB_ID/checkpoints" | jq '.latest.completed | {id, status, external_path}'
```

### B. Khởi động lại TaskManager

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker compose restart taskmanager
```

Đợi **cùng JobID** về trạng thái **RUNNING**, rồi xem checkpoint đã dùng và log sau restart:

```bash
curl -fsS "http://localhost:8081/jobs/$JOB_ID/checkpoints" | jq '.latest.restored'
docker compose logs --since "$FROM" taskmanager | grep 'key=bike-0'
bash ../_shared/flink-inspect.sh threads
```

Trong lần chạy tham chiếu, job phục hồi từ checkpoint 8, và dòng `key=bike-0 input=184 count=24` được in **hai lần** với cùng count. Record đó đã được in trước khi TaskManager dừng nhưng nằm sau mốc checkpoint 8, nên Flink đọc lại.

Thread có hậu tố `#3`, tức lần thử thứ tư. Tab **Exceptions** giải thích: lỗi đầu là `The TaskExecutor is shutting down`, hai lần kế tiếp gặp `NoResourceAvailableException` vì TaskManager mới chưa đăng ký slot. Số lần thử tùy tốc độ khởi động: một lần chạy khác dừng ở `#4`.

Kiểm tra toàn bộ log bằng công thức. Lệnh này đếm số dòng sai, kết quả đúng là `0`:

```bash
docker compose logs --since "$FROM" taskmanager | grep -oE 'input=[0-9]+ count=[0-9]+' | \
  awk -F'[= ]' '$4 != int($2 / 8) + 1 {bad++} END {print bad + 0}'
```

### C. Chỉ giết Python worker

Lỗi này chỉ có ở PyFlink: process Python chết, ví dụ vì hết RAM, còn JVM TaskManager vẫn sống.

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
bash ../_shared/flink-inspect.sh python
docker compose exec -T taskmanager pkill -f beam_boot
```

Đợi khoảng 10 giây rồi xem lại:

```bash
bash ../_shared/flink-inspect.sh python
bash ../_shared/flink-inspect.sh cluster
docker compose logs --since "$FROM" taskmanager | grep 'key=bike-0' | head -5
```

Python worker có PID mới. TaskManager giữ nguyên ID vì JVM không khởi động lại, và slot luôn sẵn sàng nên chỉ cần **một** lần thử lại. Tab **Exceptions** ghi `Python data RPC failed` hoặc `Error while waiting for BeamPythonFunctionRunner flush`, tùy lúc worker chết. Số đếm vẫn đúng công thức, vì state nằm ở JVM và checkpoint, không nằm trong process Python vừa chết. Nếu bạn đếm bằng một `dict` trong class, count sẽ quay về 1.

## Đọc ba tín hiệu recovery

| Tín hiệu | Kết luận |
| --- | --- |
| Job trở về `RUNNING` với cùng JobID | Scheduler restart job hiện tại, không phải job mới |
| REST `latest.restored` có thông tin checkpoint | Phục hồi từ snapshot. ID có thể mới hơn checkpoint thủ công, nếu một checkpoint định kỳ đã hoàn tất sau đó |
| Log sau restart giữ `count = input // 8 + 1` | State theo key và tiến độ source nhất quán |

**Exactly-once ở đây nghĩa là gì?** Mỗi input tác động lên **state** đúng một lần. Print sink ghi stdout không theo checkpoint, nên dòng log vẫn bị lặp. Muốn output cũng không lặp với consumer, xem [bài 17](../17-kafka-exactly-once/README.md).

**Job báo FAILED và không trở lại RUNNING?** Xem tab **Exceptions**: có thể đã hết 10 lần thử vì TaskManager lên quá chậm. Nếu `latest.restored` là `null`, chưa có checkpoint nào `COMPLETED` trước lúc restart, nên job chạy lại từ đầu.

**Tự kiểm tra.** Chạy lại với `--checkpoint-ms 30000`, đợi một checkpoint rồi restart TaskManager ngay trước checkpoint kế tiếp. Có bao nhiêu record được in lại? Tối đa khoảng 30 × 8 = 240, theo khoảng cách checkpoint. Khoảng cách dài thì ít tốn công chụp nhưng phải xử lý lại nhiều hơn.

## Kết thúc lab

```bash
bash ../_shared/flink-job.sh cancel "$JOB_ID"
docker compose down
```

Checkpoint nằm trong volume `flink-state` và được giữ lại. `docker compose down -v` xóa chúng.
