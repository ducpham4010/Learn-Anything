# 07 · filter

Một quy tắc chất lượng dữ liệu yêu cầu tốc độ nằm trong khoảng hợp lệ. Job nhận năm số nguyên và dùng hai nhánh để quan sát đồng thời record được nhận và record bị loại. Bạn sẽ thay ngưỡng rồi dự đoán chính xác giá trị nào chuyển nhánh. [Mã filter_range.py](../_shared/jobs/filter_range.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Viết predicate có biên đóng, biên mở và dự đoán record nào đổi nhánh.
- Kiểm tra hai nhánh lọc từ cùng một source có bù nhau hay chồng lấn.
- Biết khi nào nên chuyển sang `ProcessFunction` với side output.

## Predicate quyết định đường đi của record

```python
speeds.filter(lambda speed: args.min <= speed <= args.max).name("Accept range").print("accepted")
speeds.filter(lambda speed: speed < args.min or speed > args.max).name("Reject range").print("rejected")
```

`filter` gọi predicate cho từng record. Nếu đúng, record đi tiếp với kiểu và giá trị ban đầu, nên `filter` không cần `output_type`. Nếu sai, nhánh đó phát 0 record. Hai `filter` nối trực tiếp vào cùng source, và nhánh thứ hai dùng điều kiện bù, nên mỗi input thuộc đúng một nhánh khi `min <= max`.

```mermaid
flowchart TD
    I["Source phát một số nguyên"] --> A["Accept range"]
    I --> R["Reject range"]
    A -->|Trong khoảng| SA["Sink accepted"]
    A -->|Ngoài khoảng| X["Không phát ở nhánh này"]
    R -->|Ngoài khoảng| SR["Sink rejected"]
    R -->|Trong khoảng| X
```

### Bộ dữ liệu kiểm tra biên

Bộ `10, -1, 0, 200, 201` gồm một giá trị trong khoảng, hai đầu mút và hai giá trị vượt biên. `<=` thể hiện biên đóng. Đổi một toán tử sang `<` thì đầu mút tương ứng chỉ chuyển nhánh khi predicate reject cũng được sửa theo. Trong pipeline cần ghi lý do loại, dùng `ProcessFunction` với side output để đánh giá điều kiện một lần. [Bài 12](../12-windows/README.md) có ví dụ `OutputTag`.

## Job này trên runtime

Cả hai nhánh forward và cùng parallelism với source, nên Flink chain **cả hai nhánh** vào một vertex. UI hiển thị nhánh bằng dấu ngoặc:

```text
Source: Speed samples -> (Accept range -> Sink: Print to Std. Out, Reject range -> Sink: Print to Std. Out)
```

Hai `filter` không gộp thành một operator Python, vì chúng song song chứ không nối tiếp. Mỗi record được gửi sang Python **hai lần**, mỗi nhánh một lần.

## Thực hành

```bash
cd flink-advanced-python/07-filter
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ TaskManager xuất hiện trong [Flink UI](http://localhost:8081). Đợi lần chạy trước `FINISHED` rồi submit lần tiếp theo.

```bash
bash ../_shared/flink-job.sh run filter_range 1 --min 0 --max 200
bash ../_shared/flink-job.sh run filter_range 1 --min 1 --max 180
docker compose logs taskmanager | grep -E 'accepted>|rejected>'
```

| Khoảng hợp lệ | Accepted | Rejected |
| --- | --- | --- |
| 0–200 | 10, 0, 200 | -1, 201 |
| 1–180 | 10 | -1, 0, 200, 201 |

**Tự làm.** Gửi `--min 200 --max 0`. Terminal in `ValueError: --min must be <= --max` và UI không có job mới, vì `main()` dừng trước `env.execute()`.

## Đối chiếu và tìm lỗi

Với mỗi lần chạy, kiểm tra **accepted + rejected = 5**. So theo tập record, vì hai sink có thể ghi log xen kẽ. Nếu cả hai nhánh cùng in `200` sau khi bạn sửa điều kiện, hai predicate đã chồng lấn tại biên.

**Tự kiểm tra.** Với ngưỡng 0–200, đổi nhánh accept thành `args.min < speed <= args.max` và giữ nguyên nhánh reject. Record `0` biến mất ở **cả hai** nhánh, vì `0 < 0` sai ở cả hai điều kiện. Tổng còn 4 là dấu hiệu mất dữ liệu.

## Kết thúc lab

```bash
docker compose down
```
