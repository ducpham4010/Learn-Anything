# Apache Flink nâng cao với Python (PyFlink 2.4)

**17 bài lab, khoảng 10–12 giờ.** Khóa học đi từ kiến trúc runtime của Flink tới DataStream API, Kafka, giám sát và chịu lỗi, với mọi job viết bằng Python. Mỗi bài là một thí nghiệm nhỏ có `compose.yaml` riêng: bạn dự đoán kết quả, chạy job, rồi kiểm chứng bằng Flink UI, REST API, log hoặc Kafka.

Khóa học dành cho người đã biết Python và Docker cơ bản nhưng mới làm quen với Flink. Bạn không cần biết Java. Số thứ tự và câu hỏi của từng bài trùng với [khóa Flink Java nâng cao](../flink-advanced/README.md), nên có thể mở hai bản cạnh nhau để so sánh.

## PyFlink khác Flink Java ở đâu

Flink viết bằng Java. Khi bạn viết job bằng Python, source, sink, network, state và checkpoint vẫn chạy trong JVM. Chỉ các hàm bạn viết chạy trong Python. Bốn hệ quả sẽ gặp lại suốt khóa học:

| Điều cần biết | Hệ quả bạn quan sát được | Bài |
| --- | --- | --- |
| Hàm Python chạy trong **Python worker**, một process riêng cạnh JVM của TaskManager. Mỗi slot có một worker | `ps` trong container TaskManager thấy thêm process `python`. Hai task cùng slot in ra cùng PID | [01](01-cluster-anatomy/README.md) |
| Có **hai lớp chaining**: PyFlink gộp các hàm Python liền kề, rồi Flink gộp operator trong JVM | Tên vertex có cả dấu `,` lẫn dấu `->` | [04](04-chaining-shuffle/README.md) |
| Record sang Python theo **bundle**, mặc định tới 1000 record hoặc 1 giây | Bước Python chậm có thể giữ output và checkpoint rất lâu | [14](14-metrics-backpressure/README.md), [15](15-checkpoints/README.md) |
| Flink cần biết **kiểu dữ liệu** để chuyển record giữa Python và JVM | Thiếu `output_type` thì dữ liệu đi dưới dạng byte pickle | [05](05-datastream-map/README.md) |

## Bắt đầu từ đâu

1. Đọc [ARCHITECTURE.md](ARCHITECTURE.md), mục 1 đến 7.
2. Làm Phần I theo thứ tự. Bài 01 và 02 là nền tảng cho mọi bài sau.
3. Làm Phần II và III theo thứ tự, hoặc chọn theo nhu cầu. Mỗi bài tự khởi động cluster riêng.

## Lộ trình

### Phần I · Kiến trúc và runtime

| Bài | Câu hỏi bài trả lời | Khái niệm chính |
| --- | --- | --- |
| [01. Giải phẫu cluster](01-cluster-anatomy/README.md) | Một dòng Python trở thành operator, task, subtask, slot, thread và process nào? | JobManager, TaskManager, Python worker, vertex, subtask, slot |
| [02. Session và Application mode](02-session-vs-application/README.md) | `main()` chạy ở đâu? Cluster sống bao lâu? Lỗi của một job lan tới đâu? | Session cluster, `standalone-job`, `PythonDriver`, `run-application` |
| [03. Slot và parallelism](03-slots-parallelism/README.md) | Vì sao job có JobID mà không chạy? Tăng parallelism có nhanh hơn không? | Slot, slot sharing group, `NoResourceAvailableException` |
| [04. Chaining và shuffle](04-chaining-shuffle/README.md) | Vì sao hai `map` hiện chung một ô? Record có đổi subtask không? | Python chaining, operator chain, forward, rebalance |

### Phần II · DataStream API

| Bài | Câu hỏi bài trả lời | Khái niệm chính |
| --- | --- | --- |
| [05. DataStream và map](05-datastream-map/README.md) | Kiểu dữ liệu ở mỗi bước là gì và vì sao Flink cần biết? | `map`, `output_type`, `Types`, pickle |
| [06. flat_map](06-flatmap/README.md) | Một input sinh ra 0, 1 hay nhiều output? | `yield`, cardinality |
| [07. filter](07-filter/README.md) | Record nào đi tiếp, record nào bị loại ở biên? | Predicate, hai nhánh từ một source |
| [08. union](08-union/README.md) | Gộp nhiều nguồn cùng kiểu thì thứ tự và số record ra sao? | `union`, vertex nhiều input |
| [09. key_by, state và timer](09-keyed-state/README.md) | Key đi vào subtask nào? Vì sao một subtask nóng hơn? | `key_by`, key group, `ValueState`, timer, key skew |
| [10. reduce](10-reduce/README.md) | Rolling sum và rolling max phát gì sau mỗi record? | `reduce`, rolling aggregation |
| [11. Watermark](11-watermarks/README.md) | Event time đã tiến tới đâu khi event đến sai thứ tự? | Event time, watermark, out-of-orderness |
| [12. Window và late data](12-windows/README.md) | Khi nào window phát kết quả, phát lại, hay đẩy event ra side output? | Tumbling window, allowed lateness, side output |

### Phần III · Kafka, giám sát và chịu lỗi

| Bài | Câu hỏi bài trả lời | Khái niệm chính |
| --- | --- | --- |
| [13. Kafka partitions và offsets](13-kafka-offsets/README.md) | Job mới đọc tiếp từ đâu? Bốn reader đọc ba partition thế nào? | Partition, split, committed offset, cột `METADATA` |
| [14. Metrics, backpressure và bundle](14-metrics-backpressure/README.md) | Bước nào gây nghẽn? Bundle và thread mode đổi thông lượng ra sao? | Busy, backpressured, custom metric, bundle |
| [15. Checkpoint](15-checkpoints/README.md) | Sau khi worker chết, source và state phục hồi về mốc nào? | Checkpoint, barrier, restart strategy |
| [16. Savepoint](16-savepoints/README.md) | Đổi parallelism và nâng cấp code mà giữ được state thế nào? | Savepoint, operator UID, rescale |
| [17. Kafka exactly-once](17-kafka-exactly-once/README.md) | Vì sao một consumer thấy record trước checkpoint còn consumer kia phải chờ? | Kafka transaction, `read_committed` |

## Chuẩn bị

- Docker với Compose v2, cấp ít nhất 4 GB RAM. Mọi bài đã chạy với mức này, kể cả khi scale hai TaskManager cùng Kafka. Image chiếm khoảng 2,6 GB đĩa.
- `curl` và `jq` trên máy host để chạy [`flink-inspect.sh`](_shared/flink-inspect.sh). macOS có sẵn cả hai từ macOS 15. Trên Linux, cài `jq` bằng trình quản lý gói.
- Bash hoặc Zsh. Máy host không cần cài Python, Java hay PyFlink.

### Phiên bản

| Thành phần | Phiên bản |
| --- | --- |
| Flink và PyFlink | **2.4.0**, image nền `apache/flink:2.4.0-java17` |
| Python | **3.12**, thư viện ghim trong [`requirements.txt`](_shared/requirements.txt) |
| Kafka | **4.1.2** |
| Kafka connector | **5.1.0-2.3** |

**Kafka connector chưa có bản cho Flink 2.4.** Tới ngày 30/12/2026, bản mới nhất trên Maven Central là 5.1.0-2.3, và [trang Kafka của docs 2.4](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/datastream/kafka/) ghi `There is no connector (yet) available for Flink version 2.4.` Khóa học dùng tạm bản dành cho 2.3. Các kịch bản của bài 13 và 17 đã chạy đúng trên Flink 2.4.0, nhưng tổ hợp này không được hỗ trợ chính thức. Đừng đưa nó lên production. Mười lăm bài còn lại không dùng connector này.

Trên máy ARM như Apple Silicon, PyPI không có wheel PyFlink cho Linux, nên lần build đầu phải biên dịch PyFlink từ mã nguồn. Lần build tham chiếu mất khoảng 2,5 phút. [Docker cho PyFlink](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/resource-providers/standalone/docker/#using-flink-python-on-docker)

## Quy trình chung của mọi bài

Chạy lệnh từ thư mục của bài. Ví dụ với bài 01:

```bash
cd flink-advanced-python/01-cluster-anatomy
docker compose build jobmanager
docker compose up -d --no-build
```

Lần build đầu tạo image `learn-anything/flink-advanced-python:2.4.0`. Các bài sau dùng lại image này. Thư mục [`_shared/jobs`](_shared/jobs) được mount vào container ở `/jobs`, nên **sửa file `.py` xong là submit lại được ngay, không cần build hay restart**. Sau khi cluster lên:

1. Mở [Flink UI](http://localhost:8081) và đợi **Overview** báo đủ TaskManager và slot. Có thể kiểm tra bằng `bash ../_shared/flink-inspect.sh cluster`.
2. Với bài có Kafka (13 và 17), đợi `docker compose ps -a` báo service `topics` ở trạng thái `Exited (0)`.
3. Submit job theo README của bài.
4. Quan sát và đối chiếu với bảng kết quả dự kiến của bài.
5. Dừng lab bằng `docker compose down`.

## Công cụ dùng chung

| Công cụ | Dùng để | Ví dụ |
| --- | --- | --- |
| [`_shared/flink-job.sh`](_shared/flink-job.sh) | Gọi Flink CLI trong container `jobmanager` của bài hiện tại. `run <tên file không có .py> <parallelism> [tham số]` submit một job ở chế độ detached. Các lệnh khác như `list`, `cancel`, `stop`, `checkpoint` được chuyển thẳng cho CLI | `bash ../_shared/flink-job.sh run anatomy 2` |
| [`_shared/flink-inspect.sh`](_shared/flink-inspect.sh) | Đọc REST API và in TaskManager, slot, vertex, edge, subtask, thread. Lệnh `python` in các Python worker | `bash ../_shared/flink-inspect.sh python` |
| [`_shared/services.yaml`](_shared/services.yaml) | Định nghĩa dùng chung cho JobManager, TaskManager, Kafka. Các `compose.yaml` của bài kế thừa bằng `extends` | `FLINK_SLOTS=1 docker compose up -d --no-build` |

Mỗi lần submit, CLI in vài dòng `WARNING: Unknown module: jdk.compiler specified to --add-exports`. Chúng vô hại: image chỉ có JRE nên thiếu module đó.

| Biến môi trường | Mặc định | Ý nghĩa |
| --- | --- | --- |
| `FLINK_SLOTS` | `2` | Số slot mỗi TaskManager (`taskmanager.numberOfTaskSlots`) |
| `FLINK_SLOT_TIMEOUT` | `12 s` | `slot.request.timeout`: thời gian chờ slot, đồng thời là khoảng startup mà ResourceManager chờ TaskManager đăng ký trước khi báo thiếu slot |
| `FLINK_UI_PORT` | `8081` | Cổng UI trên host. Đặt cổng khác khi chạy hai bài cùng lúc. `flink-inspect.sh` đọc cùng biến này |

Khóa Java cũng dùng cổng 8081. Dừng lab của khóa kia trước, hoặc đặt `FLINK_UI_PORT`.

## Tự viết job mới

Tạo file trong `_shared/jobs`, rồi chạy `bash ../_shared/flink-job.sh run <tên file> <parallelism>`. Mỗi job trong khóa học nằm gọn trong một file để Flink tự gửi được các hàm bên trong tới Python worker. Nếu bạn tách hàm sang module khác, phải gửi kèm module đó bằng `-pyfs`, nếu không worker báo `ModuleNotFoundError`. [Quản lý dependency](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/dependency_management.html)

## Dữ liệu và reset

Mỗi bài có Compose project riêng (`flink-advanced-python-<số bài>-<tên>`), nên network và volume của các bài tách biệt, cũng không đụng tới khóa Java. Named volume `flink-state` giữ checkpoint và savepoint, còn `kafka-data` giữ dữ liệu Kafka của bài 13 và 17. Cả hai được giữ qua `docker compose down`. Lệnh `docker compose down -v` xóa thêm các volume đó, tức xóa checkpoint, savepoint, topic và offset của bài đang đứng.
