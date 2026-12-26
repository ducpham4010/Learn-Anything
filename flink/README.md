# Học nhanh Apache Flink với Java

Khoảng **3 giờ thực hành**. Một job đọc telemetry từ Kafka, chuẩn hóa dữ liệu, đếm số bản ghi theo thiết bị, tính tốc độ trung bình mỗi 10 giây và ghi kết quả về Kafka.

| Bài | Thời gian | Sau bài này bạn làm được gì |
| --- | ---: | --- |
| 1. Chạy pipeline Kafka | 25 phút | Build JAR, submit job, đọc đầu vào và đầu ra |
| 2. DataStream và Java | 35 phút | Đọc `map`, `flatMap`, `filter`, `keyBy`, `process`, `aggregate` và `union` |
| 3. Event time và state | 30 phút | Giải thích khi nào window phát kết quả và đẩy bản ghi muộn sang side output |
| 4. Task, slot, parallelism, metrics | 30 phút | Đọc execution graph, nhận ra giới hạn của Kafka partition và tìm bottleneck |
| 5. Checkpoint và savepoint | 40 phút | Phục hồi sau khi TaskManager restart và đổi parallelism từ savepoint |

[Giải thích các khái niệm và bài tập](concepts.md) · [Mã nguồn Java](src/main/java/learn/flink/TelemetryJob.java) · [Docker Compose](compose.yaml)

**Học từng hàm riêng lẻ:** [operators/](operators/README.md) có 23 demo Java nhỏ, mỗi demo một hàm hoặc một nhóm hàm DataStream (`map`, `flatMap`, `filter`, `keyBy`, `reduce`, state, timer, watermark, window, `union`, `connect`, broadcast state, join, partitioning, async I/O). Demo chạy local bằng `./run.sh <Demo>` trong vài giây, không cần Docker hay Kafka. Nên xem trước khi đọc [TelemetryJob.java](src/main/java/learn/flink/TelemetryJob.java) hoặc một job lớn.

## 1. Chạy pipeline

Cần Docker với Compose v2 và khoảng 6 GB RAM cấp cho Docker. Lab dùng **Flink 2.3.1, Java 17, Kafka connector 5.1.0-2.3 và Kafka 4.1.2 KRaft**. Docker tự build JAR bằng Maven. Các lệnh dưới đây chạy từ thư mục `flink/` trong Bash hoặc Zsh. Nếu từng chạy lab này với Flink 1.20, chạy `docker compose down -v` trước để xóa dữ liệu Kafka và savepoint cũ, vì Flink không đảm bảo state 1.x đọc được trên 2.x. [Phiên bản Flink và connector](https://flink.apache.org/downloads/) · [Khác biệt giữa Flink 1.x và 2.3](../flink-advanced/README.md#khi-đọc-tài-liệu-hoặc-code-flink-1x) · [Kafka Docker](https://kafka.apache.org/41/getting-started/docker/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
docker compose ps -a
docker compose logs topics
```

Service `topics` tạo `telemetry-input` và `telemetry-output`, mỗi topic 3 partitions. Đợi service này báo `Exited (0)` và [Flink UI](http://localhost:8081) có **1 TaskManager, 2 slots**. Sau đó submit job.

```bash
docker compose exec -T jobmanager flink run -d -p 2 \
  /opt/flink/usrlib/flink-course.jar
```

Giữ nguyên `JobID` từ CLI hoặc từ UI để làm bài recovery. Đợi job **RUNNING** ít nhất 5 giây rồi nạp fixture. Khoảng chờ giúp watermark operator đánh dấu subtask chưa có dữ liệu là idle.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:19092 --topic telemetry-input \
  --property parse.key=true --property key.separator=: \
  < data/telemetry.txt
```

Đọc kết quả ở terminal khác. Dừng consumer bằng `Ctrl+C` khi đã quan sát đủ.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:19092 --topic telemetry-output --from-beginning
```

### Đối chiếu đầu ra

| Record trong Kafka | Ý nghĩa |
| --- | --- |
| `bike-01,count,1,1760000001000` | Thiết bị `bike-01` có bản ghi hợp lệ đầu tiên |
| `bike-01,count,2,1760000002000` | Hai bản ghi cùng thiết bị dùng chung `ValueState` |
| `bike-02,count,2,1760000015000` | `bike-02` có state riêng. Tốc độ `-1` đã bị filter |
| `bike-01,window,1760000000000,1760000010000,2,15.0` | Hai tốc độ 10 và 20 trong window đầu tiên có trung bình 15 |
| `bike-02,window,1760000000000,1760000010000,1,30.0` | Window đầu tiên của `bike-02` có một bản ghi hợp lệ |

Các dòng từ nhiều nhánh và nhiều partition có thể xuất hiện xen kẽ. Fixture dùng chung Kafka key `lab` để giữ thứ tự đầu vào trên một partition. `flatMap` tách từng Kafka value bằng `|`, và `keyBy` phân luồng lại theo `deviceId` trong payload. Job đánh key bản ghi đầu ra bằng `deviceId`.

## 2. Đọc code và xem metrics

Mở [TelemetryJob.java](src/main/java/learn/flink/TelemetryJob.java), đọc từ `main()` rồi xuống các hàm theo thứ tự `ParseBatch` → `CountByDevice` → `SpeedTotals` → `FormatWindow`. [Bảng operator và Java](concepts.md#datastream-và-java) giải thích từng bước.

Ở UI, mở job và chọn vertex có **Split and parse batch** hoặc **Count by device**, rồi chọn tab **Metrics**. Trước lần restart đầu tiên, với một lần nạp fixture, tổng các subtask phải có **1** `malformed_readings` và **4** `processed_readings`. Có thể đọc cùng hai counter từ endpoint Prometheus trên TaskManager.

```bash
METRICS_ADDR=$(docker compose port taskmanager 9249)
curl -fsS "http://${METRICS_ADDR}/metrics" | grep -E 'malformed_readings|processed_readings'
```

Prometheus reporter là một phần của image lab. Port phía host được cấp động để chạy nhiều TaskManager trên cùng máy. [Flink Metrics](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/metrics/) · [Metric Reporters](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/metric_reporters/)

## 3. Phục hồi tự động từ checkpoint

1. Trong UI, mở tab **Checkpoints**, chờ checkpoint **Completed** sau khi đã thấy kết quả fixture. Xem ID, thời gian và kích thước.
2. Restart riêng TaskManager. Đợi cùng `JobID` trở lại **RUNNING**. Kiểm tra mục **Restored** trong tab **Checkpoints** và tab **Exceptions**.

```bash
docker compose restart taskmanager
docker compose logs --tail 80 jobmanager
```

Gửi thêm một reading. Kết quả cần tìm là `bike-01,count,3,1760000016000`, vì state của `bike-01` đã được phục hồi về 2.

```bash
printf '%s\n' 'lab:bike-01,1760000016000,50' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:19092 --topic telemetry-input \
    --property parse.key=true --property key.separator=:
```

Nếu consumer trước đó đã dừng, mở lại với `--from-beginning` và tìm đúng timestamp để phân biệt bản ghi mới. Checkpoint phục hồi cả source offsets và state của operator. Kafka sink trong lab dùng `AT_LEAST_ONCE`, nên record đầu ra có thể lặp nếu failure xảy ra sau khi Kafka đã nhận dữ liệu nhưng trước checkpoint tiếp theo. [Checkpoint](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/) · [Kafka delivery guarantees](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#fault-tolerance)

## 4. Dừng job và đổi parallelism từ savepoint

Dùng đúng `JobID` hiện tại và đợi thấy dòng `count,3` từ bước trước. Tạo savepoint rồi dừng job bằng một lệnh.

```bash
JOB_ID='thay-bang-job-id-tu-flink-ui'
docker compose exec -T jobmanager flink stop \
  --savepointPath file:///flink-state/savepoints "$JOB_ID"
```

Khi lệnh hoàn tất, lấy đường dẫn chính xác trong dòng `Savepoint completed. Path:`. Nộp lại cùng JAR từ savepoint, đổi parallelism từ **2 xuống 1**.

```bash
SAVEPOINT='file:/flink-state/savepoints/thay-bang-thu-muc-savepoint'
docker compose exec -T jobmanager flink run -d -s "$SAVEPOINT" -p 1 \
  /opt/flink/usrlib/flink-course.jar
```

Kiểm tra **JobID mới**, graph có parallelism 1 và mục **Restored** cho biết đường dẫn savepoint. Chờ **RUNNING** rồi gửi thêm một reading.

```bash
printf '%s\n' 'lab:bike-01,1760000017000,60' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:19092 --topic telemetry-input \
    --property parse.key=true --property key.separator=:
```

Kết quả cần thấy là `bike-01,count,4,1760000017000`. `uid(...)` giúp Flink gắn state trong savepoint vào đúng operator. Lab giữ nguyên UID, tên state `event-count`, kiểu `Long` và max parallelism 128. Lệnh dừng ở trên cho phép resume streaming mà không đẩy watermark lên cực đại để đóng mọi cửa sổ. [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/) · [Flink CLI](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/cli/)

## 5. Tự thay đổi lab

### Gửi một sự kiện muộn

Sau khi phục hồi từ savepoint, gửi `lab:bike-02,1760000030000,45` bằng command producer ở trên. Chờ Kafka có kết quả window thứ hai, ví dụ `bike-02,window,1760000010000,1760000020000,1,40.0`. Sau đó gửi `lab:bike-01,1760000008000,99`. Dòng `bike-01,late,1760000008000,99` cho thấy event đi vào side output của window đã đóng. Nhánh `count` vẫn cập nhật vì nhánh này xử lý mọi reading qua filter.

### Tăng lên parallelism 4

Dừng job hiện tại bằng `flink stop` để lấy savepoint mới. Sau đó chạy `docker compose up -d --no-build --scale taskmanager=2 taskmanager` và đợi UI hiện **4 slots**. Nộp lại bằng `flink run -d -s "$SAVEPOINT" -p 4 ...` với đường dẫn mới. Mở graph xem số subtasks. Topic nguồn có 3 partitions, nên chỉ tối đa 3 source reader có partition để đọc. Fixture hiện đi qua một partition vì dùng một Kafka key. Muốn thấy nhiều partition có dữ liệu, gửi thêm các Kafka key khác nhau rồi dùng `--property print.partition=true` ở consumer của **topic đầu vào** để xác nhận phân bố thực tế.

### Dừng môi trường

```bash
docker compose down
```

Hai named volume giữ dữ liệu Kafka và các snapshot. JobManager lab chạy không có HA. Nếu hạ cả Compose stack và cần tiếp tục job, hãy tạo savepoint trước và submit lại từ savepoint sau khi khởi động. Để chạy bài từ đầu với dữ liệu sạch, dùng `docker compose down -v`. Lệnh này xóa dữ liệu Kafka và state của lab.
