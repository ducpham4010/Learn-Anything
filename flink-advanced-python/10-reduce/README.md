# 10 · reduce và rolling aggregation

Cùng một luồng tốc độ, bạn muốn có **tổng hoặc giá trị lớn nhất ngay sau mỗi reading của từng xe**. `reduce` hợp với bài toán vì giá trị đang tích lũy, record mới và kết quả đều dùng cùng kiểu. [Mã rolling_reduce.py](../_shared/jobs/rolling_reduce.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Dùng `reduce` cho phép gộp có cùng kiểu input và output.
- Dự đoán giá trị lũy kế phát ra sau mỗi record của từng key.
- Biết khi nào cần `aggregate` với accumulator thay vì `reduce`.

## Rolling reduce giữ gì cho mỗi key?

```python
combine = max if args.mode == "max" else lambda previous, value: previous + value

.key_by(lambda reading: reading[0], key_type=Types.STRING())
.reduce(lambda previous, reading: (previous[0], combine(previous[1], reading[1])))
```

`key_by` nhóm theo device ID. Flink lưu aggregate trước của mỗi key. Reading đầu tiên của một key được dùng làm aggregate và phát ngay, hàm `reduce` chưa được gọi. Từ lần sau, hàm kết hợp aggregate trước với reading mới, lưu kết quả và phát ra. Kết quả luôn cùng kiểu với input nên không cần `output_type`.

```mermaid
flowchart TD
    I["Reading của một xe"] --> K["key_by device ID"]
    K --> D{"Key có aggregate trước đó?"}
    D -->|Chưa| F["Dùng reading đầu làm aggregate"]
    D -->|Có| R["Kết hợp previous và reading"]
    F --> U["Lưu state của key"]
    R --> U
    U --> O["Phát một giá trị lũy kế"]
```

| Lượt nhận cho `bike-01` | `previous` ở chế độ sum | Reading mới | Giá trị được phát |
| --- | ---: | ---: | ---: |
| 1 | Chưa có | 10 | 10 |
| 2 | 10 | 2 | 12 |
| 3 | 12 | 18 | 30 |

Giá trị `12` là tổng tại thời điểm đọc xong record thứ hai. Consumer nhận chuỗi cập nhật lũy kế cho cùng key có thể chỉ giữ giá trị mới nhất. Muốn kết quả theo khoảng thời gian, cần window. [Bài 12 · Window](../12-windows/README.md)

## Job này trên runtime

Ngay cả khi p=1, `key_by` vẫn tạo edge `HASH`, nên job có hai vertex, 2 subtask và 1 slot:

```text
Source: Five readings -> _stream_key_by_map_operator  --HASH-->  Rolling sum per device -> Sink: Print to Std. Out
```

Operator `reduce` giữ **một giá trị cho mỗi key** trong keyed state. Đây chính là cơ chế `ValueState` ở [bài 09](../09-keyed-state/README.md), chỉ khác là PyFlink quản lý state thay bạn.

## Thực hành

```bash
cd flink-advanced-python/10-reduce
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi TaskManager đăng ký. Chạy từng job và đợi `FINISHED` giữa hai lần.

```bash
bash ../_shared/flink-job.sh run rolling_reduce 1 --mode sum
bash ../_shared/flink-job.sh run rolling_reduce 1 --mode max
docker compose logs taskmanager | grep -E '(sum|max)(:[0-9]+)?>'
```

| Key | Các reading | Rolling sum | Rolling max |
| --- | --- | --- | --- |
| `bike-01` | 10, 2, 18 | 10, 12, 30 | 10, 10, 18 |
| `bike-02` | 7, 6 | 7, 13 | 7, 7 |

**Tự thử.** Đổi parallelism lên 2. Các giá trị của từng key không đổi, vì `from_collection` có một source subtask và mỗi key đi tới một subtask, nên thứ tự trong từng key được giữ. Tiền tố đổi thành `sum:1>` và `sum:2>`, theo sink subtask. Log của hai key có thể xen kẽ, hãy grep theo từng key trước khi so với bảng.

## Đọc log lũy kế và giá trị cuối

| Câu hỏi | Cách đối chiếu |
| --- | --- |
| Có mấy output trên năm reading? | Năm. Rolling reduce phát sau từng reading |
| Vì sao max của `bike-01` in `10` hai lần? | Reading thứ hai là 2, max vẫn bằng 10 và bước reduce vẫn phát giá trị hiện tại |
| Có thể lấy trung bình bằng `(previous + reading) / 2`? | Không. Với 10, 2, 18 phép tính đó ra 12, còn trung bình đúng là 10. Cần lưu cả count và sum trong accumulator như [bài 12](../12-windows/README.md) |
| Nếu nhiều nguồn cùng phát một key thì chuỗi trung gian có cố định không? | Không, vì thứ tự tới giữa các nguồn không cố định. Sum và max cuối vẫn như nhau |

## Kết thúc lab

```bash
docker compose down
```
