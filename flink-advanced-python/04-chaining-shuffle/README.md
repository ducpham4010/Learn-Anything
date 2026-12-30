# 04 · Hai lớp chaining và đường đi của record giữa các subtask

Trong code có hai phép `map` riêng biệt, nhưng Flink UI có lúc vẽ chúng chung một ô, có lúc tách hai ô. Record ở subtask 0 của map thứ nhất có lúc tới subtask 0 của map thứ hai, có lúc tới subtask 1. Với PyFlink còn thêm một câu hỏi: hai hàm Python có gọi thẳng nhau không, hay mỗi record phải quay về JVM ở giữa? Bài này tách ba câu hỏi đó bằng cách chạy cùng 16 số, cùng parallelism 2, ở bốn chế độ. [Mã chaining.py](../_shared/jobs/chaining.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Phân biệt Python chaining với operator chaining của JVM, và nhận ra từng loại qua dấu `,` và `->` trong tên vertex.
- Đọc kiểu edge (`FORWARD`, `REBALANCE`, `HASH`) và dự đoán record đi tới subtask nào.
- Biết khi nào nên chủ động cắt chain.

**Nên làm trước:** [Bài 01](../01-cluster-anatomy/README.md) và [bài 03](../03-slots-parallelism/README.md).

## 1. Ba câu hỏi khác nhau

| Câu hỏi | Khái niệm | Quyết định bởi | Thấy ở đâu |
| --- | --- | --- | --- |
| Các hàm Python liền kề có được gộp để **gọi thẳng nhau trong Python** không? | Python chaining | `python.operator-chaining.enabled`, mặc định `true` | Dấu `,` trong tên vertex |
| Các operator có chạy trong **cùng một thread JVM** không? | Operator chaining | `disable_operator_chaining()`, `start_new_chain()`, `disable_chaining()` | Dấu `->` trong tên vertex, số ô trên đồ thị |
| Record từ subtask i đi tới subtask **nào** ở downstream? | Partitioning | Partitioner của edge: mặc định forward, hoặc `rebalance()`, `key_by()` | Nhãn trên mũi tên của đồ thị |

```mermaid
flowchart TD
    subgraph A["Có Python chaining: Origin label, Destination label"]
        direction LR
        a0["JVM"] -->|"gửi 1 lần"| a1["Python: hàm 1 gọi hàm 2"] -->|"nhận 1 lần"| a2["JVM"]
    end
    subgraph B["Không có: Origin label -> Destination label"]
        direction LR
        b0["JVM"] --> b1["Python: hàm 1"] --> b2["JVM"] --> b3["Python: hàm 2"] --> b4["JVM"]
    end
    A ~~~ B
```

Ở cả hai trường hợp trong hình, JVM vẫn có thể chỉ dùng một thread. Khác biệt là số lần record được serialize và đi qua gRPC.

### Khi nào hai operator chain được trong JVM

Hai operator liền kề A → B được ghép vào cùng chain khi **tất cả** điều kiện sau đúng:

1. Edge giữa A và B là **forward**.
2. A và B có **cùng parallelism**.
3. A và B ở **cùng slot sharing group**.
4. B chỉ có **một input**. Operator sau `union` có hai input nên bắt đầu chain mới.
5. Chaining không bị tắt cho job hoặc cho riêng A, B.

Theo tài liệu PyFlink, các cách cắt chain này (`key_by`, `rebalance`, `start_new_chain`, khác parallelism, khác slot sharing group) cũng cắt luôn Python chaining tại điểm đó. [Operator Chaining](https://nightlies.apache.org/flink/flink-docs-release-2.4/api/python/user_guide/datastream/operators.html#operator-chaining)

### Các kiểu phân phối record

| Kiểu edge | Sinh ra từ | Record đi đâu |
| --- | --- | --- |
| `FORWARD` | Mặc định khi hai operator cùng parallelism | Subtask i → subtask i |
| `REBALANCE` | `rebalance()`, hoặc mặc định khi parallelism khác nhau | Vòng tròn qua mọi subtask downstream |
| `HASH` | `key_by(...)` | Subtask giữ key group của key. Xem bài 09 |
| `RESCALE` | `rescale()` | Vòng tròn trong một nhóm nhỏ downstream |
| `BROADCAST` | `broadcast()` | Mọi subtask downstream |

[Physical partitioning](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/datastream/operators/overview/#physical-partitioning)

## 2. Code của lab

```python
if args.mode in ("python-unchained", "unchained"):
    config.set_boolean("python.operator-chaining.enabled", False)   # lớp 1: Python
env = StreamExecutionEnvironment.get_execution_environment(config)
if args.mode == "unchained":
    env.disable_operator_chaining()                                 # lớp 2: JVM

labeled = (env.from_source(numbers, WatermarkStrategy.no_watermarks(), "Numbers")
           .map(LabelOrigin(), output_type=Types.STRING()).name("Origin label"))
if args.mode == "shuffle":
    labeled = labeled.rebalance()                                   # đổi edge thành rebalance
labeled.map(LabelDestination(), output_type=Types.STRING()).name("Destination label").print("route")
```

Hai class đọc `runtime_context.get_index_of_this_subtask()` trong `open()`. Mỗi dòng output vì vậy có dạng `input=<số> origin=<subtask map đầu> destination=<subtask map sau>`.

## 3. Dự đoán

| Chế độ | Python chaining | JVM chaining | Edge giữa hai map | Vertex | Subtask | `origin` và `destination` |
| --- | --- | --- | --- | ---: | ---: | --- |
| `chained` | Có | Có | Không có, gọi thẳng trong Python | 1 | 2 | Luôn bằng nhau |
| `python-unchained` | Không | Có | Forward, trong cùng thread JVM | 1 | 2 | Luôn bằng nhau |
| `unchained` | Không | Không | `FORWARD` | 4 | 8 | Luôn bằng nhau |
| `shuffle` | Bị `rebalance` cắt | Bị `rebalance` cắt | `REBALANCE` | 2 | 4 | Một nửa số record đổi chỉ số |

Cả bốn chế độ chỉ cần 2 slot, vì mọi vertex ở chung slot sharing group `default`.

## 4. Thực hành

```bash
cd flink-advanced-python/04-chaining-shuffle
docker compose build jobmanager
docker compose up -d --no-build
bash ../_shared/flink-inspect.sh cluster
```

Đợi cluster báo 2 slot. Mỗi job chỉ chạy vài giây với 16 record. Submit từng chế độ, ghi JobID, đợi **FINISHED**, rồi đọc đồ thị và log của job đó:

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
bash ../_shared/flink-job.sh run chaining 2 --mode chained
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-inspect.sh job "$JOB_ID"
docker compose logs --since "$FROM" taskmanager | grep 'destination='
```

Lặp lại các lệnh trên với `--mode python-unchained`, `--mode unchained` và `--mode shuffle`. Gán lại `FROM` trước mỗi lần submit để log không lẫn giữa các chế độ.

Đếm số record đổi chỉ số subtask ở chế độ `shuffle`:

```bash
docker compose logs --since "$FROM" taskmanager | grep -cE 'origin=0 destination=1|origin=1 destination=0'
```

## 5. Đối chiếu kết quả

Kết quả thật với Flink 2.4.0:

| Chế độ | Vertex trên UI | Edge | Dòng output | Record đổi subtask |
| --- | --- | --- | ---: | ---: |
| `chained` | `Source: Numbers -> Origin label, Destination label -> Sink: Print to Std. Out` | Không có | 16 | 0 |
| `python-unchained` | `Source: Numbers -> Origin label -> Destination label -> Sink: Print to Std. Out` | Không có | 16 | 0 |
| `unchained` | `Source: Numbers`, `Origin label`, `Destination label`, `Sink: Print to Std. Out` | 3 × `FORWARD` | 16 | 0 |
| `shuffle` | `Source: Numbers -> Origin label` và `Destination label -> Sink: Print to Std. Out` | `REBALANCE` | 16 | 8 |

Hai chế độ đầu có đồ thị giống hệt nhau, một ô. Chỉ tên vertex khác: `Origin label, Destination label` là một operator Python, còn `Origin label -> Destination label` là hai operator chung một thread JVM.

Một đoạn log của chế độ `shuffle`:

```text
route:2> input=8 origin=1 destination=1
route:1> input=9 origin=1 destination=0
route:2> input=10 origin=1 destination=1
route:1> input=11 origin=1 destination=0
```

Subtask 1 của map đầu gửi xen kẽ sang subtask 1 và subtask 0 của map sau. Mỗi upstream subtask có 8 record, chia đều cho hai downstream subtask, nên đúng 8/16 record đổi chỉ số. Số cụ thể nào đổi thì khác giữa các lần chạy. Tiền tố `route:2>` là số thứ tự của sink subtask, bắt đầu từ 1.

**Khi kết quả khác dự đoán:** nếu số dòng khác 16, log đang lẫn nhiều lần chạy. Dùng `--since "$FROM"` như trên. Nếu `flink-inspect.sh job` báo không có job RUNNING, job đã xong, hãy truyền JobID.

## 6. Chi phí và khi nào cắt chain

| Ranh giới giữa hai hàm | Mỗi record phải trả |
| --- | --- |
| Gộp trong Python (dấu `,`) | Một lời gọi hàm Python |
| Cùng thread JVM (dấu `->`) | Serialize về JVM rồi sang Python lại, qua gRPC |
| Khác vertex | Như trên, cộng thêm network buffer, có thể cộng TCP |

Mặc định, hãy để Flink gộp. Chủ động cắt chain bằng `start_new_chain()` hoặc `disable_chaining()` khi cần đo riêng một bước nặng, như bài 14, hoặc khi muốn một bước chạy song song với bước trước nó trên thread khác.

## 7. Tự làm và tự kiểm tra

Sửa [`chaining.py`](../_shared/jobs/chaining.py) rồi submit lại. Kết quả dưới đây đã chạy thử.

1. **Thay `labeled.rebalance()` bằng `labeled.key_by(lambda v: len(v) % 2)`.** Edge đổi thành `HASH` và vertex đầu có thêm `_stream_key_by_map_operator`. Trong lần thử, cả 16 record tới cùng `destination=0`: hai key 0 và 1 tình cờ thuộc cùng một subtask. Khác với rebalance, `key_by` không hứa chia đều.
2. **Thêm `.start_new_chain()` trước `.name("Destination label")`, chạy `--mode chained`.** Có 2 vertex: `Source: Numbers -> Origin label` và `Destination label -> Sink: Print to Std. Out`. Edge là `FORWARD`, nên `origin` vẫn bằng `destination`.
3. **Ở chế độ `unchained`, job có 8 subtask. Có bao nhiêu Python worker?** Hai. Số worker theo số slot, không theo số subtask.

[Bài 03 · Slot và parallelism](../03-slots-parallelism/README.md) · [Bài 09 · key_by và state](../09-keyed-state/README.md)

## Kết thúc lab

```bash
docker compose down
```
