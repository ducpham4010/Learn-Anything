# 15 · Checkpoint và recovery tự động

Job liên tục đếm readings của tám xe. Bạn sẽ cho worker dừng giữa chừng, rồi dùng JobID, metadata checkpoint và số đếm để xác nhận source lẫn state phục hồi về cùng một mốc. [Mã RecoveryJob](../_shared/src/main/java/learn/flink/advanced/RecoveryJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích checkpoint lưu gì: vị trí source và state của operator tại cùng một ranh giới.
- Tạo checkpoint, làm TaskManager dừng và xác nhận job tự phục hồi từ checkpoint.
- Phân biệt restart strategy (khi nào thử lại) với checkpoint (lấy lại state ở mốc nào).

## Checkpoint lưu gì và tái lập job thế nào?

Checkpoint là snapshot nhất quán của tiến độ source và state của operators tại một ranh giới logic. Source Flink lưu tiến độ đọc. Với source sequence của lab, tiến độ là vị trí còn phải đọc của split. `ValueState` giữ bộ đếm cho từng xe. Flink đưa checkpoint barrier qua dataflow, snapshot state tại ranh giới đó và ghi nhận checkpoint hoàn tất sau khi nhận đủ xác nhận. Với nhiều input và aligned checkpoint, operator phối hợp barrier của các input. Job p=1 trong lab được chọn để dễ lần theo record.

```mermaid
sequenceDiagram
    participant J as JobManager
    participant S as Sequence source
    participant O as Keyed operator
    participant V as Shared storage
    J->>S: Trigger checkpoint n
    S->>V: Lưu tiến độ source
    S->>O: Phát barrier n
    O->>V: Lưu ValueState theo key
    O-->>J: Acknowledge snapshot
    S-->>J: Acknowledge snapshot
    Note over J: Checkpoint n hoàn tất khi đủ xác nhận
    J->>S: Khi restart, khôi phục tiến độ từ n
    J->>O: Khôi phục state từ n
```

Sơ đồ giản lược các task và xác nhận của sink. Trong lab, JobManager và TaskManager đều mount `/flink-state`. Checkpoint storage giữ snapshot trên filesystem đó. Restart strategy fixed-delay được đặt trong `RecoveryJob` để job thử chạy lại sau lỗi worker. Hai phần cấu hình giải quyết hai việc: **khi nào thử restart** và **lấy state ở mốc nào**. [Flink Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/checkpointing/) · [Checkpoint Storage](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/)

## Job này trên runtime

```text
Source: Sequence source  --HASH-->  Count per device -> Sink: Print to Std. Out
```

Với p=1, job có 2 vertex, 2 subtask và 1 slot. Checkpoint barrier đi từ source qua edge `HASH` tới operator đếm. Source subtask chụp vị trí đọc, operator đếm chụp `ValueState` của mọi key nó giữ. Khi TaskManager dừng, **cả hai subtask** đều mất, vì cùng nằm trên TaskManager đó. JobMaster deploy lại cả hai với attempt mới, và mỗi subtask nạp lại phần snapshot của mình. Hậu tố attempt trong tên thread tăng lên. Lần chạy tham chiếu cho thấy `#2` thay vì `#1`. Tab **Exceptions** giải thích: lỗi đầu là `The TaskExecutor is shutting down`, còn lần thử lại đầu tiên gặp `NoResourceAvailableException` vì TaskManager mới chưa kịp đăng ký slot. Restart strategy fixed-delay cho phép tối đa 5 lần thử, mỗi lần cách 2 giây, nên lần thử sau thành công. Xem bằng `bash ../_shared/flink-inspect.sh threads` trước và sau khi restart:

```text
  thread: Count per device -> Sink: Print to Std. Out (1/1)#0
  thread: Source: Sequence source (1/1)#0
...
  thread: Count per device -> Sink: Print to Std. Out (1/1)#2
  thread: Source: Sequence source (1/1)#2
```

## Thực hành

```bash
cd flink-advanced/15-checkpoints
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

## Đọc ba tín hiệu recovery

| Tín hiệu | Kết luận |
| --- | --- |
| Job trở về `RUNNING` với cùng JobID | Scheduler restart lần thực thi của job hiện tại |
| REST `latest.restored` có thông tin checkpoint | Phục hồi từ snapshot. ID được phục hồi có thể mới hơn checkpoint thủ công nếu một periodic checkpoint đã hoàn tất sau đó |
| Log sau restart giữ bất biến `floor(input / 8) + 1` | State theo key và tiến độ source nhất quán |

Ví dụ snapshot lưu state `bike-0` là 6 sau input 40. Nếu 48 đã được in rồi worker dừng trước checkpoint tiếp theo, Flink có thể đọc lại 48 và in count 7 lần nữa. Stdout giúp nhìn thấy replay. Muốn quan sát khi dữ liệu xuất ra được commit cùng tiến độ xử lý, xem bài Kafka exactly-once.

**Job báo FAILED và không trở lại RUNNING?** Kiểm tra slot, tab **Exceptions**, restart attempts và khả năng đọc snapshot của worker. Nếu `latest.restored` rỗng, kiểm tra có checkpoint `COMPLETED` **trước lúc restart** hay chưa. [Bài 16 · Savepoint](../16-savepoints/README.md) · [Bài 17 · Kafka exactly-once](../17-kafka-exactly-once/README.md)

## Kết thúc lab

```bash
bash ../_shared/flink-job.sh cancel "$JOB_ID"
docker compose down
```
