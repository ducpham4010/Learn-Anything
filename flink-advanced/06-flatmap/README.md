# 06 · flatMap

Một Kafka message có thể chứa cả batch, ví dụ `bike-01|bike-02`. Job downstream muốn xử lý từng ID như một record riêng, kể cả khi có message rỗng. Lab dùng ba chuỗi trong bộ nhớ để tái hiện bài toán này và đếm chính xác số record phát ra. [Mã FlatMapJob](../_shared/src/main/java/learn/flink/advanced/FlatMapJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích hợp đồng "0 đến nhiều output" của `flatMap` và vai trò của `Collector`.
- Đếm chính xác số record mỗi bước phát ra, kể cả input rỗng.
- Phân biệt `flatMap` phát nhiều record với `map` phát một record kiểu list.

## Hợp đồng 0 → nhiều của flatMap

Hàm `flatMap(String batch, Collector<String> output)` có kiểu trả về `void`. Mỗi lần `output.collect(device)` phát một record. Hàm có thể gọi collector nhiều lần trong cùng một input hoặc kết thúc mà không gọi lần nào. Nếu dùng `map` trả `List<String>`, Flink nhìn thấy một **record kiểu list** trên mỗi input, kể cả list rỗng. Hai cách thiết kế sẽ tạo hợp đồng khác nhau cho operator kế tiếp. [DataStream operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/)

```mermaid
flowchart TD
    A["Nhận một batch"] --> B["Tách token theo dấu pipe"]
    B --> C["Trim từng token"]
    C --> D{"Token có ký tự?"}
    D -->|Có| E["Collector phát một ID"]
    D -->|Không| F["Bỏ qua token"]
    E --> G{"Còn token?"}
    F --> G
    G -->|Còn| C
    G -->|Hết| H["Kết thúc batch"]
```

## Lần theo một message có dữ liệu bẩn

Với `" bike-03 | |bike-04 "`, `split` tạo ba token. `trim` ra `bike-03`, chuỗi rỗng và `bike-04`. `if (!device.isEmpty())` chỉ gọi collector hai lần. `batch.split("\\|")` dùng regex đã escape dấu pipe để tách theo ký tự. Nếu thay delimiter, đối chiếu với regex thực tế của Java trước khi thử lại.

## Job này trên runtime

Job có một vertex `Source: Three batches -> Emit zero or more devices -> Sink: Print to Std. Out`, một subtask và một slot khi p=1. `flatMap` đổi **số record** đi qua edge, không đổi số subtask hay cách chain: sink vẫn nhận record qua lời gọi hàm trong cùng thread, mỗi lần `output.collect(...)` là một lần gọi sink.

## Thực hành

```bash
cd flink-advanced/06-flatmap
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký trong [Flink UI](http://localhost:8081), submit job rồi đợi `FINISHED`.

```bash
bash ../_shared/flink-job.sh run FlatMapJob 1
docker compose logs taskmanager | grep 'device>'
```

| Đầu vào | Số lần gọi collector |
| --- | ---: |
| `bike-01\|bike-02` | 2 |
| Chuỗi rỗng | 0 |
| ` bike-03 \| \|bike-04 ` | 2 |

**Tự làm.** Thay `flatMap` bằng `map` trả `List<String>` cho mỗi batch. Xem log và trả lời có bao nhiêu record đi tới sink. Đáp án là ba record kiểu list, trong khi job gốc phát bốn record kiểu string.

## Đọc log theo cardinality

Log của một lần chạy sạch phải có đủ bốn giá trị `bike-01`, `bike-02`, `bike-03` và `bike-04`. Batch rỗng và token chỉ chứa khoảng trắng đều không tạo dòng `device>`. Nếu có dòng trắng, kiểm tra `trim()` và điều kiện trước `collect()`. Nếu số dòng gấp đôi, khoanh lại thời gian của lần submit vì `docker compose logs` mặc định đọc cả các lần chạy cũ.

**Tự kiểm tra.** Nếu input là `"bike-01|bike-01"` thì có hai dòng giống nhau. `flatMap` ở đây tách batch, còn deduplicate theo device ID cần thêm quy tắc trạng thái hoặc cửa sổ. [Bài 09 · Keyed state](../09-keyed-state/README.md)

## Kết thúc lab

```bash
docker compose down
```
