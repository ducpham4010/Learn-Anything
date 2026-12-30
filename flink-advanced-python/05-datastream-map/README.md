# 05 · DataStream và map

Job nhận ba chuỗi CSV và chuyển từng chuỗi thành một cặp gồm mã thiết bị và tốc độ sau khi nhân hệ số. Với input `bike-01,10` và hệ số `2`, map phát `(bike-01,20)`. Qua bài này, bạn cần xác định được **kiểu dữ liệu ở mỗi bước**, **nơi hàm Python thực thi** và **vì sao Flink cần biết kiểu đầu ra dù Python không bắt khai báo kiểu**. [Mã map_csv.py](../_shared/jobs/map_csv.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Chỉ ra kiểu dữ liệu ở từng bước và vai trò của `output_type`.
- Phân biệt code chạy một lần ở client với code chạy cho từng record trong Python worker.
- Tìm output của print sink, và tìm dòng Python gây lỗi trong một stack trace dài.

## DataStream và vòng đời của job

`DataStream` mô tả một luồng record và vị trí của luồng đó trong đồ thị xử lý. Gọi `from_collection`, `map` và `print` lần lượt đăng ký source, phép biến đổi và sink. `env.execute()` mới submit job. `main()` chạy ở client, trong lab là một process tạm trong container `jobmanager`. Hàm `parse` chạy trong Python worker cạnh TaskManager. Source có ba record nên job tự về `FINISHED`.

```mermaid
flowchart TD
    C["flink run -py chạy main() ở client"] --> G["Khai báo source, map, sink"]
    G --> E["env.execute() nộp đồ thị"]
    E --> J["JobManager lập lịch"]
    J --> S["JVM TaskManager: source phát dòng CSV"]
    S -->|"gRPC"| P["Python worker: parse(line)"]
    P -->|"gRPC, tuple có kiểu"| K["JVM TaskManager: print sink"]
    K --> L["Log service taskmanager"]
```

## Đọc phép biến đổi trong code

```python
def parse(line):
    device, speed = line.split(",", 1)
    return device, int(speed) * args.factor

output_type = Types.TUPLE([Types.STRING(), Types.INT()]) if args.typed == "true" else None
```

| Đoạn code | Kiểu và tác dụng |
| --- | --- |
| `from_collection([...], type_info=Types.STRING())` | Luồng chứa ba dòng CSV, kiểu chuỗi |
| `line.split(",", 1)` | Tách tối đa một lần, ra mã thiết bị và tốc độ |
| `return device, int(speed) * args.factor` | Trả một tuple cho đúng một record |
| `.map(parse, output_type=output_type)` | Khai báo kiểu đầu ra để Flink chuyển record sang JVM đúng định dạng |
| `.name(...)` và `.print("mapped")` | Đặt tên operator trong UI và tiền tố dòng kết quả ở sink |

**`output_type` để làm gì?** Record phải đi từ process Python sang JVM, nên cần một định dạng nhị phân mà cả hai bên hiểu. Có hai trường hợp:

- **Khai báo kiểu.** Tuple được mã hóa thành `Tuple2<String, Integer>` của Java. Sink, state và connector viết bằng Java đọc được từng trường.
- **Không khai báo.** PyFlink dùng `Types.PICKLED_BYTE_ARRAY()`. JVM chỉ thấy một mảng byte pickle và không hiểu nội dung. Các hàm Python phía sau vẫn đọc được vì chúng unpickle lại.

Hãy luôn khai báo kiểu trước một sink hoặc connector của Java, ví dụ `KafkaSink`. [Data Types](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/datastream/data_types.html)

## Job này trên runtime

Ba operator nối nhau bằng edge forward và cùng parallelism 1, nên Flink chain thành **một vertex**:

```text
Source: Three CSV lines -> Map CSV to typed tuple -> Sink: Print to Std. Out
```

| Đơn vị | Số lượng khi p=1 | Ý nghĩa |
| --- | ---: | --- |
| Operator | 3 | Source, map, sink |
| Vertex, subtask, thread JVM | 1 | Cả ba operator trong một chain |
| Python worker | 1 | Chạy `parse`. Source và sink không cần Python |
| Slot | 1 | Còn 1 slot trống trên TaskManager 2 slot |

`parse` là hàm lồng trong `main()` và dùng `args.factor`. `cloudpickle` đóng gói cả hàm lẫn giá trị `args`, nên worker đọc được `factor` dù `main()` không chạy ở đó. [Bài 01 · Giải phẫu cluster](../01-cluster-anatomy/README.md)

## Thực hành

### A. Chạy với hai hệ số

```bash
cd flink-advanced-python/05-datastream-map
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi [Flink UI](http://localhost:8081) có slot rồi submit. Job mất khoảng 2 giây, chủ yếu để khởi động Python worker. Chờ job `FINISHED` trước khi đọc log.

```bash
bash ../_shared/flink-job.sh run map_csv 1 --factor 2
docker compose logs taskmanager | grep 'mapped>'
```

Kết quả gồm `(bike-01,20)`, `(bike-02,40)` và `(bike-03,0)`. Chạy lại với `--factor 3` để kiểm tra có đúng ba record nữa.

### B. Bỏ khai báo kiểu

```bash
bash ../_shared/flink-job.sh run map_csv 1 --typed false
docker compose logs taskmanager | grep 'mapped>' | tail -3
```

Ba dòng mới có dạng khác:

```text
mapped> ('bike-01', 20)
mapped> ('bike-02', 40)
mapped> ('bike-03', 0)
```

Đây là cách **Python** in tuple, có dấu nháy và dấu cách. Vì JVM không đọc được byte pickle, `print()` của PyFlink chèn thêm một map gọi `str()` trước sink. Mở job trong UI để thấy tên vertex có thêm bước đó: `Map CSV to typed tuple, Map`.

### C. Làm hỏng một dòng

Trong [`map_csv.py`](../_shared/jobs/map_csv.py), đổi `"bike-02,20"` thành `"bike-02,abc"`, lưu file rồi submit lại ngay với `--factor 2`. Không cần build. Job chuyển **FAILED**. Mở tab **Exceptions**: phần lớn stack trace là của Java, còn nguyên nhân nằm ở traceback Python bên trong:

```text
  File "/jobs/map_csv.py", line 16, in parse
ValueError: invalid literal for int() with base 10: 'abc'
```

Đó là cách đọc mọi lỗi PyFlink lúc chạy: tìm dòng `File "/jobs/...` cuối cùng. Sửa lại file về `"bike-02,20"` khi xong.

## Đối chiếu và tự kiểm tra

| Đầu vào | `--factor 2` | `--factor 3` | `--factor 2 --typed false` |
| --- | --- | --- | --- |
| `bike-01,10` | `(bike-01,20)` | `(bike-01,30)` | `('bike-01', 20)` |
| `bike-02,20` | `(bike-02,40)` | `(bike-02,60)` | `('bike-02', 40)` |
| `bike-03,0` | `(bike-03,0)` | `(bike-03,0)` | `('bike-03', 0)` |

- **UI báo FINISHED nhưng terminal submit không có ba tuple?** Print sink ghi ở TaskManager. Tìm bằng `docker compose logs taskmanager`.
- **Khai báo sai kiểu thì sao?** Thử đổi `Types.INT()` thành `Types.STRING()`. Python không kiểm tra lúc submit, nên job chỉ lỗi khi mã hóa record đầu tiên: `AttributeError: 'int' object has no attribute 'encode'`.
- **Chạy p=2 có mấy subtask?** Ba. `from_collection` luôn có parallelism 1, nên source đứng riêng và nối sang map bằng edge `REBALANCE`: 1 + 2 subtask, 2 vertex. [Bài 04 · Chaining](../04-chaining-shuffle/README.md)

## Kết thúc lab

```bash
docker compose down
```
