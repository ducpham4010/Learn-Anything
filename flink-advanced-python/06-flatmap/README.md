# 06 · flat_map

Một Kafka message có thể chứa cả batch, ví dụ `bike-01|bike-02`. Job downstream muốn xử lý từng ID như một record riêng, kể cả khi có message rỗng. Lab dùng ba chuỗi trong bộ nhớ để tái hiện bài toán này và đếm chính xác số record phát ra. [Mã flat_map.py](../_shared/jobs/flat_map.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Giải thích hợp đồng "0 đến nhiều output" của `flat_map` và vai trò của `yield`.
- Đếm chính xác số record mỗi bước phát ra, kể cả input rỗng.
- Phân biệt `flat_map` phát nhiều record với `map` phát một record kiểu list.

## Hợp đồng 0 → nhiều của flat_map

Hàm truyền vào `flat_map` trả về một iterable, thường là generator. Mỗi lần `yield` phát **một record**. Hàm có thể `yield` nhiều lần cho cùng một input, hoặc kết thúc mà không `yield` lần nào. Bản Java dùng `Collector.collect(...)` cho cùng việc đó.

Nếu dùng `map` và trả về một list, Flink nhìn thấy **một record kiểu list** cho mỗi input, kể cả list rỗng. Hai cách tạo ra hợp đồng khác nhau cho operator kế tiếp. [Operators](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/datastream/operators.html)

```mermaid
flowchart TD
    A["Nhận một batch"] --> B["split theo dấu pipe"]
    B --> C["strip từng token"]
    C --> D{"Token có ký tự?"}
    D -->|Có| E["yield một ID"]
    D -->|Không| F["Bỏ qua token"]
    E --> G{"Còn token?"}
    F --> G
    G -->|Còn| C
    G -->|Hết| H["Kết thúc batch"]
```

## Lần theo một message có dữ liệu bẩn

```python
def split_devices(batch):
    for token in batch.split("|"):
        device = token.strip()
        if device:
            yield device
```

Với `" bike-03 | |bike-04 "`, `split` tạo ba token. `strip` ra `bike-03`, chuỗi rỗng và `bike-04`. Điều kiện `if device:` chỉ cho `yield` hai lần. Chuỗi rỗng `""` vẫn tạo một token rỗng (`"".split("|")` là `[""]`), và token đó cũng bị bỏ.

## Job này trên runtime

Job có một vertex, một subtask, một slot và một Python worker khi p=1:

```text
Source: Three batches -> Emit zero or more devices -> Sink: Print to Std. Out
```

`flat_map` đổi **số record** đi qua, không đổi số subtask hay cách chain.

## Thực hành

```bash
cd flink-advanced-python/06-flatmap
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager đăng ký trong [Flink UI](http://localhost:8081), submit job rồi đợi `FINISHED`.

```bash
bash ../_shared/flink-job.sh run flat_map 1
docker compose logs taskmanager | grep 'device>'
```

| Đầu vào | Số lần `yield` |
| --- | ---: |
| `bike-01\|bike-02` | 2 |
| Chuỗi rỗng | 0 |
| ` bike-03 \| \|bike-04 ` | 2 |

**Tự làm.** Trong [`flat_map.py`](../_shared/jobs/flat_map.py), thay lời gọi `.flat_map(...)` bằng:

```python
.map(lambda batch: list(split_devices(batch)), output_type=Types.LIST(Types.STRING()))
```

Submit lại. Trước khi xem log, trả lời: có bao nhiêu record đi tới sink? Đáp án là **ba**, gồm `[bike-01, bike-02]`, `[]` và `[bike-03, bike-04]`, trong khi job gốc phát bốn record kiểu chuỗi.

## Đọc log theo cardinality

Log của một lần chạy phải có đủ bốn giá trị `bike-01`, `bike-02`, `bike-03` và `bike-04`. Batch rỗng và token chỉ chứa khoảng trắng đều không tạo dòng `device>`.

- **Có dòng trắng?** Kiểm tra `strip()` và điều kiện trước `yield`.
- **Số dòng gấp đôi?** `docker compose logs` đọc cả các lần chạy cũ. Thêm `--since` với thời điểm submit.
- **Job FAILED với `TypeError: 'NoneType' object is not iterable`?** Hàm đang dùng `return device` thay vì `yield device`. Với batch rỗng, hàm kết thúc mà không trả gì, tức trả `None`. Nếu dữ liệu không có batch rỗng thì còn khó nhận ra hơn: job FINISHED nhưng log in từng ký tự `b`, `i`, `k`, `e`, vì chuỗi cũng là iterable.

**Tự kiểm tra.** Nếu input là `"bike-01|bike-01"` thì có hai dòng giống nhau. `flat_map` chỉ tách batch. Muốn loại trùng theo device ID cần thêm state. [Bài 09 · Keyed state](../09-keyed-state/README.md)

## Kết thúc lab

```bash
docker compose down
```
