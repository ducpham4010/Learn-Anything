# 07 · Slot, task và parallelism

**Câu hỏi của bài** là slot do đâu quyết định, vì sao job thiếu slot và tăng parallelism làm thay đổi gì. [SlotsJob.java](../_shared/src/main/java/learn/flink/advanced/SlotsJob.java) phát 160 records. Map chờ 75 ms ở mỗi record để mô phỏng một thao tác I/O đồng bộ. Job tắt chaining để thấy ba vertex riêng trong UI.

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

```bash
docker compose down
```
