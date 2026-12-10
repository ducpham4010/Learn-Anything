# 07 · filter

Một quy tắc chất lượng dữ liệu yêu cầu tốc độ nằm trong khoảng hợp lệ. Job nhận năm số nguyên và dùng hai nhánh để quan sát đồng thời record được nhận và record bị loại. Bạn sẽ thay ngưỡng rồi dự đoán chính xác giá trị nào chuyển nhánh. [Mã FilterJob](../_shared/src/main/java/learn/flink/advanced/FilterJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Viết predicate có biên đóng, biên mở và dự đoán record nào đổi nhánh.
- Kiểm tra hai nhánh lọc từ cùng một source có bù nhau hay chồng lấn.
- Biết khi nào nên chuyển sang `ProcessFunction` với side output.

## Predicate quyết định đường đi của record

`filter(speed -> speed >= min && speed <= max)` gọi predicate cho từng record. Nếu đúng, record đi tiếp với kiểu và giá trị ban đầu. Nếu sai, nhánh đó phát 0 record. Trong lab, hai `filter` nối trực tiếp vào cùng source. Nhánh thứ hai áp dụng điều kiện bù `speed < min || speed > max`, nên mỗi input thuộc đúng một nhánh khi `min <= max`.

```mermaid
flowchart TD
    I["Source phát một số nguyên"] --> A["Filter accept"]
    I --> R["Filter reject"]
    A -->|Trong khoảng| SA["Sink accepted"]
    A -->|Ngoài khoảng| X["Không phát ở nhánh này"]
    R -->|Ngoài khoảng| SR["Sink rejected"]
    R -->|Trong khoảng| X
```

### Tách quy tắc nghiệp vụ khỏi điều kiện biên

Bộ dữ liệu `10, -1, 0, 200, 201` kiểm tra một giá trị trong khoảng, hai đầu mút và hai giá trị vượt biên. `>=` và `<=` thể hiện biên đóng. Đổi một toán tử sang `>` thì đầu mút tương ứng đổi nhánh nếu predicate reject cũng được cập nhật. Trong pipeline cần ghi lý do loại, có thể rẽ nhánh bằng `ProcessFunction` và side output để đánh giá điều kiện một lần. [DataStream operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/) · [Side outputs](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/side_output/)

## Job này trên runtime

Source có hai downstream: `Accept range` và `Reject range`. Cả hai edge đều forward và cùng parallelism, nên Flink chain **cả hai nhánh** vào một vertex. UI hiển thị nhánh bằng dấu ngoặc:

```text
Source: Speed samples -> (Accept range -> Sink: Print to Std. Out, Reject range -> Sink: Print to Std. Out)
```

Với p=1, job có một subtask, một thread, một slot. Thread đó lấy từng record từ source, gọi predicate của nhánh accept, rồi gọi predicate của nhánh reject. Mỗi record được đánh giá **hai lần**, mỗi nhánh một lần.

## Thực hành

```bash
cd flink-advanced/07-filter
docker compose build jobmanager
docker compose up -d --no-build
```

Chờ worker xuất hiện trong [Flink UI](http://localhost:8081). Đợi lần chạy trước `FINISHED` rồi submit lần tiếp theo.

```bash
bash ../_shared/flink-job.sh run FilterJob 1 --min 0 --max 200
bash ../_shared/flink-job.sh run FilterJob 1 --min 1 --max 180
docker compose logs taskmanager | grep -E 'accepted>|rejected>'
```

| Khoảng hợp lệ | Accepted | Rejected |
| --- | --- | --- |
| 0–200 | 10, 0, 200 | -1, 201 |
| 1–180 | 10 | -1, 0, 200, 201 |

**Tự làm.** Gửi `--min 200 --max 0`. CLI trả lỗi trước khi job graph được nộp. Nếu muốn gắn lý do loại trên từng record trong cùng một lượt xử lý, thử chuyển sang `ProcessFunction` với side output. Bài window áp dụng side output để xuất event muộn.

## Đối chiếu và tìm lỗi

Với mỗi lần chạy, kiểm tra **accepted + rejected = 5**. So theo tập record vì hai sink có thể ghi log xen kẽ. Khi nhập `--min 200 --max 0`, `main` ném `IllegalArgumentException` trước `env.execute()`. Nếu terminal báo lỗi và UI không có job mới, điều đó khớp với thứ tự thực thi. Nếu cả hai nhánh cùng in tốc độ `200` sau khi sửa điều kiện, hai predicate đã chồng lấn tại biên.

**Tự kiểm tra.** Với ngưỡng 0–200, thay `>= min` bằng `> min` ở nhánh accept rồi giữ nguyên nhánh reject. Record `0` biến mất ở cả hai nhánh, vì `0 > 0` và `0 < 0` đều sai.

## Kết thúc lab

```bash
docker compose down
```
