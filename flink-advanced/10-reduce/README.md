# 10 · reduce và rolling aggregation

Cùng một luồng tốc độ, bạn muốn có **tổng hoặc giá trị lớn nhất ngay sau mỗi reading của từng xe**. `reduce` hợp với bài toán vì giá trị đang tích lũy, record mới và kết quả đều dùng cùng kiểu. [Mã ReduceJob](../_shared/src/main/java/learn/flink/advanced/ReduceJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Dùng `reduce` cho phép gộp có cùng kiểu input và output.
- Dự đoán giá trị lũy kế phát ra sau mỗi record của từng key.
- Biết khi nào cần `aggregate` với accumulator thay vì `reduce`.

## Rolling reduce giữ gì cho mỗi key?

`keyBy(reading -> reading.f0)` nhóm theo device ID. Flink lưu aggregate trước của key. Với reading đầu tiên, Flink dùng chính reading làm aggregate và phát ngay. Từ lần sau, `reduce((previous, next) -> ...)` kết hợp aggregate trước với reading mới, lưu kết quả và phát record cùng kiểu `Tuple2<String, Integer>`.

```mermaid
flowchart TD
    I["Reading của một xe"] --> K["keyBy device ID"]
    K --> D{"Key có aggregate trước đó?"}
    D -->|Chưa| F["Dùng reading đầu làm aggregate"]
    D -->|Có| R["Kết hợp previous và next"]
    F --> U["Lưu state của key"]
    R --> U
    U --> O["Phát một giá trị lũy kế"]
```

| Lượt nhận cho `bike-01` | `previous` ở chế độ sum | Reading mới | Giá trị được phát |
| --- | ---: | ---: | ---: |
| 1 | Chưa có | 10 | 10 |
| 2 | 10 | 2 | 12 |
| 3 | 12 | 18 | 30 |

Giá trị `12` là tổng tại thời điểm đọc xong record thứ hai. Consumer xử lý bản cập nhật lũy kế cho cùng key có thể giữ giá trị mới nhất. Nếu sum/max dùng window, quy tắc thời gian và thời điểm phát kết quả phụ thuộc window và trigger. [DataStream Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/) · [Bài 12 · Window](../12-windows/README.md)

## Job này trên runtime

Ngay cả khi p=1, `keyBy` vẫn tạo edge `HASH`, nên job có hai vertex:

```text
Source: Five readings  --HASH-->  Rolling sum per device -> Sink: Print to Std. Out
```

Job có 2 subtask, 1 slot. Operator `reduce` giữ **một giá trị cho mỗi key** trong keyed state: aggregate gần nhất của key đó. Đây chính là cơ chế `ValueState` ở [bài 09](../09-keyed-state/README.md), chỉ khác là Flink quản lý state thay bạn.

## Thực hành

```bash
cd flink-advanced/10-reduce
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi TaskManager đăng ký. Chạy từng job ở parallelism 1 và đợi `FINISHED` giữa hai lần.

```bash
bash ../_shared/flink-job.sh run ReduceJob 1 --mode sum
bash ../_shared/flink-job.sh run ReduceJob 1 --mode max
docker compose logs taskmanager | grep -E 'sum>|max>'
```

| Key | Các reading | Rolling sum | Rolling max |
| --- | --- | --- | --- |
| `bike-01` | 10, 2, 18 | 10, 12, 30 | 10, 10, 18 |
| `bike-02` | 7, 6 | 7, 13 | 7, 7 |

**Tự thử.** Đổi parallelism lên 2 và đối chiếu giá trị cuối của từng key. Các dòng trung gian có thể đến theo thứ tự khác khi nhiều source subtasks chạy. Nếu muốn tính trung bình theo window, cần lưu cả số lượng và tổng trong accumulator như [bài 12](../12-windows/README.md).

## Đọc log lũy kế và giá trị cuối

| Câu hỏi | Cách đối chiếu |
| --- | --- |
| Có mấy output trên năm readings? | Năm, vì rolling reduce của lab phát sau từng reading |
| Vì sao max của `bike-01` in `10` hai lần? | Reading thứ hai là 2, max vẫn bằng 10 và bước reduce vẫn phát giá trị hiện tại |
| Có thể lấy trung bình bằng `(previous + next) / 2`? | Không. Với 10, 2, 18 phép tính đó ra 12, còn trung bình đúng là 10. Cần lưu cả count và sum |
| Khi tăng p, cần giữ điều kiện gì để chuỗi trung gian giống hệt? | Cần giữ cùng thứ tự tới của reading trong từng key. Sum/max cuối vẫn như nhau trong mẫu này dù một key nhận record ở thứ tự khác |

Khi chạy p=2, grep theo `bike-01` trước khi so với bảng vì log của hai key có thể xen kẽ.

## Kết thúc lab

```bash
docker compose down
```
