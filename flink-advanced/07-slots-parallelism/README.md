# 07 · Slot, task và parallelism

Lab phát 160 records và cho mỗi map subtask chờ 75 ms trên một record để mô phỏng I/O đồng bộ. Mày sẽ thay sức chứa cluster và cách nhóm task độc lập với parallelism. Qua đó xác định được job thiếu tài nguyên ở bước lập lịch hay đang chạy nhưng xử lý chậm. [Mã SlotsJob](../_shared/src/main/java/learn/flink/advanced/SlotsJob.java) · [Kiến trúc các lab](../ARCHITECTURE.md)

## Ai đặt số slot và ai quyết định số subtask?

**Operator** là bước logic như Source, Simulated I/O hay Print. Đặt parallelism 2 tạo hai subtask cho mỗi bước. Bài gọi `disableOperatorChaining()`, nên graph có ba vertex riêng, tổng cộng sáu subtask ở p=2. **TaskManager** là worker JVM đăng ký slot với cluster. **Slot** là đơn vị scheduler dùng để phân bổ tài nguyên trên worker. Một slot có thể chứa subtask của nhiều vertex nếu chúng cùng **slot sharing group**.

```mermaid
flowchart TD
    C["Compose đặt FLINK_SLOTS"] --> T["TaskManager đăng ký slot"]
    T --> P["JobManager biết slot khả dụng"]
    S["CLI submit parallelism và graph"] --> R["Scheduler tính yêu cầu slot"]
    R --> D{"Có đủ slot phù hợp?"}
    P --> D
    D -->|Có| E["Deploy subtasks lên worker"]
    D -->|Chưa| W["Chờ slot"]
    W -->|Hết timeout trong lab| F["Job FAILED"]
```

### Ánh xạ cùng một graph vào slot

| Cấu hình của `SlotsJob` | Source | Map | Print | Slot cần trong lab |
| --- | --- | --- | --- | ---: |
| p=1, group mặc định | 1 subtask | 1 subtask | 1 subtask | 1 |
| p=2, group mặc định | 2 subtasks | 2 subtasks | 2 subtasks | 2 |
| p=2, `--isolate true` | 2 trong `default` | 2 trong `workers` | 2 trong `workers` | 4 |

Ví dụ ở hàng giữa, một slot có thể chứa source, map và print subtask, còn slot kia chứa các instance còn lại. Ở hàng cuối, source phải có hai slot riêng cho group `default` và hai slot nữa cho group `workers`. Bảng dùng profile tài nguyên đồng nhất của lab. Cluster khác còn phải xét slot đang bị job khác chiếm và khả năng đáp ứng resource profile.

## Cấu hình cần đối chiếu

| Thành phần | Giá trị và nơi đặt |
| --- | --- |
| Slot trên mỗi worker | `taskmanager.numberOfTaskSlots` trong `FLINK_PROPERTIES`. Compose lấy giá trị từ `FLINK_SLOTS`, mặc định 2 |
| Tổng slot cluster | Tổng số slot worker đã đăng ký. Hai worker, mỗi worker hai slot, cho tổng bốn slot |
| Parallelism của job | Flink CLI `-p`. Bài dùng giá trị này cho mỗi vertex |
| Scheduler | `Default`, slot request timeout 12 giây, restart strategy `none` để dễ thấy lỗi |
| Tài nguyên | Slot đại diện cho một phần tài nguyên của TaskManager. Thêm slot trong cùng TaskManager làm tăng số vị trí scheduler. Flink chia managed memory giữa các slot, còn CPU của container vẫn dùng chung |

Trong bài này, các vertex cùng slot sharing group có thể chia sẻ slot. Với một group, nhu cầu slot theo parallelism lớn nhất trong group. Khi tách thành hai group và tất cả vertex đều có parallelism 2, job cần 2 slot cho mỗi group. [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/) · [Scheduling](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/internals/job_scheduling/) · [Configuration](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/)

## A. Một slot, job xin hai

```bash
docker compose build jobmanager
FLINK_SLOTS=1 docker compose up -d --no-build
```

Đợi [Flink UI](http://localhost:8081) báo **1 TaskManager, 1 slot**. Submit và ghi lại JobID.

```bash
bash ../_shared/flink-job.sh run SlotsJob 2
```

CLI có thể trả JobID ngay vì job đã được nhận. Scheduler cần hai slot, chờ cấp tài nguyên rồi đưa job về **FAILED** sau timeout. Mở tab **Exceptions** và tìm `NoResourceAvailableException`. Kiểm tra `docker compose logs jobmanager` nếu muốn thấy lỗi scheduler. Đây là cấu hình của lab, các scheduler và restart strategy khác có thể cho trạng thái hoặc thời gian chờ khác.

## B. Giữ nguyên workload, đo p=1 và p=2

Khi vẫn còn một slot, chạy job parallelism 1. Sau khi **FINISHED**, ghi duration từ UI.

```bash
bash ../_shared/flink-job.sh run SlotsJob 1
```

Đặt **2 slot trên cùng TaskManager** rồi đợi UI có hai slot. JobManager vẫn phục vụ UI và lịch sử job. Chạy lại cùng 160 records và 75 ms mỗi record.

```bash
FLINK_SLOTS=2 docker compose up -d --no-build --no-deps --force-recreate taskmanager
bash ../_shared/flink-job.sh run SlotsJob 2
docker compose logs taskmanager | grep -E 'worker=[01] parallelism=2'
```

| Parallelism | Điều cần thấy | Thời gian chờ I/O lý thuyết |
| --- | --- | ---: |
| 1 | Cả 160 records chạy qua một map subtask | 160 × 75 ms ≈ 12 giây |
| 2 | Có `worker=0` và `worker=1`, mỗi worker xử lý khoảng 80 records | 80 × 75 ms ≈ 6 giây |

Một lượt chạy với Flink 1.20.6 cho duration **12,27 giây ở p=1** và **6,44 giây ở p=2**. Duration trong UI còn gồm startup, scheduling và chuyển dữ liệu. Kết quả gần gấp đôi là do hai subtask có thể chờ I/O đồng thời trong thí nghiệm. Với workload CPU-bound, key skew hoặc sink có giới hạn, cần đo lại throughput và độ trễ.

## C. Hai slot sharing groups, cùng parallelism

Sau khi B kết thúc, chạy với `--isolate true`. Source dùng group `default`, còn map và print dùng group `workers`. So kết quả khi cluster có 2 slot và 4 slot.

```bash
bash ../_shared/flink-job.sh run SlotsJob 2 --isolate true
```

Đợi job **FAILED**, rồi thêm một TaskManager. Khi UI báo **2 TaskManagers, 4 slots**, chạy lại.

```bash
FLINK_SLOTS=2 docker compose up -d --no-build --no-deps --scale taskmanager=2 taskmanager
bash ../_shared/flink-job.sh run SlotsJob 2 --isolate true
```

Job lần này chạy và **FINISHED**. Vẫn có hai map subtasks. Bốn slot đáp ứng yêu cầu của hai nhóm. So graph của B và C để thấy số vertex giống nhau dù nhu cầu slot khác nhau.

**Tự kiểm tra.** Một TaskManager có bốn slot có đủ cho C không? Với profile mặc định của lab, đủ slot để schedule. Hai TaskManager tạo hai JVM riêng, nên cách phân bố memory, CPU và chi phí trao đổi dữ liệu có thể thay đổi.

## Cách đọc thí nghiệm

1. Lúc thiếu slot, **JobID chỉ xác nhận job đã được nhận**. Mở **Exceptions** sau timeout để tìm nguyên nhân cấp tài nguyên. Nếu UI báo đủ tổng slot mà vẫn lỗi, kiểm tra slot đang khả dụng và các job chiếm chỗ.
2. Lúc đo thời gian, chờ từng job xong trước khi đổi cấu hình. Trong log p=2, kiểm tra có cả hai `worker` và vẫn đủ 160 records. Hai worker trong log là hai **map subtask**, có thể nằm trên cùng một TaskManager JVM.
3. Lúc isolate, vẫn cùng p=2 và cùng số record. Hai slot thêm dùng để đáp ứng nhóm tài nguyên riêng. Số map subtask và khối lượng xử lý của nó giữ nguyên.

**Tự kiểm tra.** Cùng hai slots, so một TaskManager có hai slot với hai TaskManagers mỗi worker một slot. Cả hai có thể schedule cùng graph mặc định p=2. CPU, heap JVM, managed memory và việc dữ liệu đi qua mạng có thể khác, nên duration cần được đo lại. [Bài 08 · Chaining và shuffle](../08-chaining-shuffle/README.md)

## Kết thúc lab

```bash
docker compose down
```
