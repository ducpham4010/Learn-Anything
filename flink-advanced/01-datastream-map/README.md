# 01 · DataStream và map

Job nhận ba chuỗi CSV và chuyển từng chuỗi thành một cặp gồm mã thiết bị và tốc độ sau khi nhân hệ số. Với input `bike-01,10` và hệ số `2`, map phát `(bike-01,20)`. Qua bài này, bạn cần xác định được **kiểu dữ liệu ở mỗi bước**, **nơi Java code thực thi** và **vì sao Flink cần biết kiểu đầu ra**. [Mã MapJob](../_shared/src/main/java/learn/flink/advanced/MapJob.java) · [Kiến trúc các lab](../ARCHITECTURE.md)

## DataStream và vòng đời của job

`DataStream<T>` mô tả một luồng record kiểu `T` và vị trí của luồng đó trong đồ thị xử lý. Gọi `fromData`, `map` và `print` lần lượt đăng ký source, phép biến đổi và sink. `env.execute()` submit job. Trong Compose lab, CLI chạy trong container `jobmanager`, còn code trong hàm map được chạy bởi các subtask trên `taskmanager`. Vì vậy, log do `print("mapped")` tạo ra nằm ở TaskManager. Source có ba record nên job có thể tự về `FINISHED`.

```mermaid
flowchart TD
    C["Flink CLI chạy main"] --> G["Khai báo đồ thị job"]
    G --> E["env.execute"]
    E --> J["JobManager lập lịch"]
    J --> S["TaskManager chạy source và map"]
    S --> P["Print sink ghi stdout"]
    P --> L["Log service taskmanager"]
```

## Đọc phép biến đổi trong code

| Đoạn code | Kiểu và tác dụng |
| --- | --- |
| `env.fromData(...)` | `DataStream<String>` chứa ba dòng CSV |
| `line.split(",", 2)` | Tách mã thiết bị và tốc độ của record đang xử lý |
| `Tuple2.of(fields[0], Integer.parseInt(fields[1]) * factor)` | Trả `Tuple2<String, Integer>` từ đúng một record |
| `.returns(Types.TUPLE(Types.STRING, Types.INT))` | Khai báo kiểu cụ thể cho Flink khi Java lambda và generic không cung cấp đủ thông tin suy kiểu |
| `.name(...)` và `.print("mapped")` | Đặt tên operator trong UI và tiền tố dòng kết quả ở sink |

Kiểu `T` giúp Flink xác định serializer để chuyển và lưu dữ liệu trong runtime. Java type erasure có thể làm mất tham số kiểu generic khi Flink phân tích lambda. `returns(...)` bổ sung metadata, còn việc biến đổi giá trị nằm trong thân lambda. Nếu input chứa `bike-01,abc`, bước parse tốc độ sẽ ném `NumberFormatException`. Lab dùng CSV hợp lệ để tập trung vào hợp đồng 1 → 1 của `map`. [Data Types and Serialization](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/serialization/types_serialization/) · [DataStream operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/)

## Thực hành

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi [Flink UI](http://localhost:8081) có slot rồi submit. Chờ job `FINISHED` trước khi đọc log.

```bash
bash ../_shared/flink-job.sh run MapJob 1 --factor 2
docker compose logs taskmanager | grep 'mapped>'
```

Kết quả gồm `(bike-01,20)`, `(bike-02,40)` và `(bike-03,0)`. Chạy lại với `--factor 3` để kiểm tra có đúng ba record nữa và schema y như cũ.

**Thử sửa code.** Tạm bỏ `.returns(...)`, build lại và thực hiện `docker compose up -d --no-build --force-recreate` trước khi submit lại. Quan sát Flink có suy ra được kiểu generic từ lambda trong môi trường đó hay báo lỗi type extraction. Sau đó viết một `MapFunction<String, Tuple2<String, Integer>>` có kiểu đầu ra cụ thể và so kết quả.

## Đối chiếu và tự kiểm tra

| Đầu vào | `--factor 2` | `--factor 3` |
| --- | --- | --- |
| `bike-01,10` | `(bike-01,20)` | `(bike-01,30)` |
| `bike-02,20` | `(bike-02,40)` | `(bike-02,60)` |
| `bike-03,0` | `(bike-03,0)` | `(bike-03,0)` |

**UI báo FINISHED nhưng terminal submit không có ba tuple?** Tìm bằng `docker compose logs taskmanager`. **UI báo FAILED?** Mở tab **Exceptions** để phân biệt lỗi phân tích kiểu lúc xây graph với lỗi parse record lúc thực thi. Trong graph, nhiều operator có thể hiện chung một vertex vì chaining. Bài 08 sẽ tách khái niệm này. [Bài 08 · Chaining](../08-chaining-shuffle/README.md)

## Kết thúc lab

```bash
docker compose down
```
