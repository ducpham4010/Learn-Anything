# 04 · Operator chaining và đường đi của record giữa các subtask

Trong code có hai phép `map` riêng biệt, nhưng Flink UI có lúc vẽ chúng chung một ô, có lúc tách hai ô. Record ở subtask 0 của map thứ nhất có lúc tới subtask 0 của map thứ hai, có lúc tới subtask 1. Bài này tách hai câu hỏi hay bị gộp làm một: **operator nào được ghép chạy chung một thread (chaining)** và **record được chia cho subtask downstream nào (partitioning)**. Job giữ parallelism 2, chạy cùng 16 số ở ba chế độ. [Mã ChainingJob](../_shared/src/main/java/learn/flink/advanced/ChainingJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Nêu điều kiện để hai operator chain với nhau, và dùng API để bật, tắt hoặc cắt chain.
- Đọc kiểu edge (`FORWARD`, `REBALANCE`, `HASH`) trên UI hoặc REST và dự đoán record đi tới subtask nào.
- Giải thích chi phí của một edge không chain và khi nào nên chủ động tắt chaining.

**Nên làm trước:** [Bài 01](../01-cluster-anatomy/README.md) và [bài 03](../03-slots-parallelism/README.md).

## 1. Hai câu hỏi khác nhau

| Câu hỏi | Khái niệm | Quyết định bởi | Thấy ở đâu |
| --- | --- | --- | --- |
| Các operator có chạy trong **cùng một thread** không? | Operator chaining | Điều kiện chain và API `disableOperatorChaining`, `startNewChain`, `disableChaining` | Số ô trên đồ thị, tên vertex nối bằng `->`, số thread |
| Record từ subtask i đi tới subtask **nào** ở downstream? | Partitioning | Partitioner của edge: mặc định forward, hoặc `rebalance()`, `keyBy()`… | Nhãn trên mũi tên của đồ thị, `ship_strategy` trong `GET /jobs/<id>/plan` |

Trong một chain, operator sau được gọi trực tiếp bằng lời gọi hàm Java trong cùng thread. Record không bị serialize và không qua buffer. Giữa hai vertex, record luôn được serialize vào network buffer. Nếu hai subtask ở khác TaskManager, record còn đi qua TCP.

### Khi nào hai operator chain được

Hai operator liền kề A → B được ghép vào cùng chain khi **tất cả** điều kiện sau đúng:

1. Edge giữa A và B là **forward**, tức subtask i của A chỉ gửi tới subtask i của B.
2. A và B có **cùng parallelism**.
3. A và B ở **cùng slot sharing group**.
4. B chỉ có **một input**. Operator sau `union` hay `connect` có hai input nên bắt đầu chain mới.
5. Chaining không bị tắt cho job hoặc cho riêng A, B.

| API | Phạm vi | Tác dụng |
| --- | --- | --- |
| `env.disableOperatorChaining()` | Cả job | Mọi operator thành vertex riêng |
| `.startNewChain()` | Một operator | Operator này bắt đầu chain mới, không nối với operator trước. Bài 14 dùng cách này |
| `.disableChaining()` | Một operator | Operator này không chain với trước lẫn sau |
| `.slotSharingGroup("x")` | Một operator | Khác group thì không chain được. Bài 03 dùng cách này |

### Các kiểu phân phối record

```mermaid
flowchart LR
    subgraph F["FORWARD"]
        fa0["Upstream 0"] --> fb0["Downstream 0"]
        fa1["Upstream 1"] --> fb1["Downstream 1"]
    end
    subgraph R["REBALANCE"]
        ra0["Upstream 0"] --> rb0["Downstream 0"]
        ra0 --> rb1["Downstream 1"]
        ra1["Upstream 1"] --> rb0
        ra1 --> rb1
    end
```

| Kiểu edge | Sinh ra từ | Record đi đâu | Ghi chú |
| --- | --- | --- | --- |
| `FORWARD` | Mặc định khi hai operator cùng parallelism | Subtask i → subtask i | Điều kiện cần để chain |
| `REBALANCE` | `rebalance()`, hoặc mặc định khi parallelism khác nhau | Vòng tròn qua mọi subtask downstream | Cân bằng tải khi upstream lệch |
| `HASH` | `keyBy(...)` | Subtask giữ key group của key | Cùng key luôn cùng subtask. Xem bài 09 |
| `RESCALE` | `rescale()` | Vòng tròn trong một nhóm nhỏ downstream | Ít kết nối hơn rebalance |
| `BROADCAST` | `broadcast()` | Mọi subtask downstream | Dùng cho dữ liệu cấu hình nhỏ |

[Task chaining and resource groups](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#task-chaining-and-resource-groups) · [Physical partitioning](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#physical-partitioning)

## 2. Code của lab

```java
DataStream<String> labeled = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Numbers")
        .map(new LabelOrigin()).name("Origin label");          // gắn origin = chỉ số subtask của map đầu

DataStream<String> beforeDestination = switch (mode) {
    case "chained" -> labeled;                                 // giữ nguyên: edge forward, cho phép chain
    case "unchained" -> { env.disableOperatorChaining(); yield labeled; }  // edge vẫn forward, nhưng tắt chain
    case "shuffle" -> labeled.rebalance();                     // đổi edge thành rebalance
    ...
};
beforeDestination.map(new LabelDestination()).name("Destination label").print("route");
```

`LabelOrigin` và `LabelDestination` đọc `getRuntimeContext().getTaskInfo().getIndexOfThisSubtask()`. Mỗi dòng output vì vậy có dạng `input=<số> origin=<subtask map đầu> destination=<subtask map sau>`. Source phát 16 số, 0 đến 15, chia thành hai split. Source subtask nào nhận split nào không cố định, nên một số có thể có `origin=0` ở lần chạy này và `origin=1` ở lần chạy khác.

## 3. Dự đoán

| Chế độ | Edge giữa hai map | Chain? | Vertex | Subtask | Slot | `origin` và `destination` |
| --- | --- | --- | ---: | ---: | ---: | --- |
| `chained` | `FORWARD` | Có | 1 | 2 | 2 | Luôn bằng nhau |
| `unchained` | `FORWARD` | Không, chaining bị tắt | 4 | 8 | 2 | Luôn bằng nhau, vì edge vẫn forward |
| `shuffle` | `REBALANCE` | Không, edge không forward | 2 | 4 | 2 | Một nửa số record đổi chỉ số |

Ở chế độ `unchained`, mọi edge vẫn là forward. Tắt chaining **không** làm record đổi subtask. Nó chỉ tách mỗi operator ra thread riêng và thêm bước serialize qua buffer. Cả ba chế độ chỉ cần 2 slot, vì mọi vertex ở chung slot sharing group `default`.

## 4. Thực hành

```bash
cd flink-advanced/04-chaining-shuffle
docker compose build jobmanager
docker compose up -d --no-build
bash ../_shared/flink-inspect.sh cluster
```

Đợi cluster báo 2 slot. Mỗi job chỉ chạy vài giây với 16 record. Submit từng chế độ, ghi JobID, rồi đọc đồ thị và log của job đó:

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
bash ../_shared/flink-job.sh run ChainingJob 2 --mode chained
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-inspect.sh job "$JOB_ID"
docker compose logs --since "$FROM" taskmanager | grep 'destination='
```

Lặp lại ba lệnh trên với `--mode unchained` và `--mode shuffle`. Gán lại `FROM` trước mỗi lần submit để log không lẫn giữa các chế độ. Trong UI, mở từng job và so số ô trên đồ thị với nhãn trên mũi tên.

Đếm số record đổi chỉ số subtask ở chế độ `shuffle`:

```bash
docker compose logs --since "$FROM" taskmanager | grep -cE 'origin=0 destination=1|origin=1 destination=0'
```

## 5. Đối chiếu kết quả

Kết quả thật với Flink 1.20.6:

| Chế độ | Vertex trên UI | Edge | Dòng output | Record đổi subtask |
| --- | --- | --- | ---: | ---: |
| `chained` | `Source: Numbers -> Origin label -> Destination label -> Sink: Print to Std. Out` | Không có | 16 | 0 |
| `unchained` | `Source: Numbers`, `Origin label`, `Destination label`, `Sink: Print to Std. Out` | 3 × `FORWARD` | 16 | 0 |
| `shuffle` | `Source: Numbers -> Origin label` và `Destination label -> Sink: Print to Std. Out` | `REBALANCE` | 16 | 8 |

Một đoạn log của chế độ `shuffle`:

```text
route:2> input=0 origin=0 destination=1
route:1> input=1 origin=0 destination=0
route:2> input=2 origin=0 destination=1
route:2> input=4 origin=0 destination=1
```

Subtask 0 của map đầu gửi xen kẽ sang subtask 1 và subtask 0 của map sau. Mỗi upstream subtask có 8 record, chia đều cho hai downstream subtask. Vì vậy đúng một nửa số record, 8/16, đổi chỉ số. Subtask downstream nhận record đầu tiên được chọn ngẫu nhiên, nên số cụ thể đổi chỉ số có thể khác giữa các lần chạy, còn tổng 8 thì không đổi. Tiền tố `route:2>` là số thứ tự của sink subtask, bắt đầu từ 1, nên `route:2>` khớp với `destination=1`.

**Khi kết quả khác dự đoán:**

- **Số dòng khác 16.** Log lẫn nhiều lần chạy. Dùng `--since "$FROM"` như trên, hoặc lọc theo thời điểm submit.
- **Chỉ nhìn số slot thì ba chế độ trông giống nhau.** Đúng, cả ba đều dùng 2 slot. Muốn phân biệt, so số vertex và kiểu edge bằng `flink-inspect.sh job`, rồi đối chiếu `origin` với `destination`.

## 6. Chi phí và khi nào tắt chaining

| Chain | Không chain |
| --- | --- |
| Record truyền bằng lời gọi hàm, không serialize | Mỗi record serialize vào buffer, deserialize ở downstream |
| Ít thread, ít buffer | Mỗi vertex có thread và buffer riêng |
| Metrics gộp cho cả chain, khó biết operator nào chậm | Metrics busy, backpressure riêng cho từng operator |

Mặc định, hãy để Flink chain. Chủ động cắt chain bằng `startNewChain()` hoặc `disableChaining()` khi cần đo riêng một operator nặng, như bài 14 tách source khỏi map chậm, hoặc khi muốn một bước nặng chạy song song với bước trước nó trên thread khác.

## 7. Tự làm và tự kiểm tra

1. **Thay `rebalance()` bằng `keyBy(value -> value.length() % 2)` rồi build lại.** Đồ thị có edge `HASH`. Mọi record có cùng độ dài chuỗi luôn tới cùng một subtask. Khác với rebalance, phân bố phụ thuộc vào key, không chia đều.
2. **Thêm `.startNewChain()` sau `.name("Destination label")` ở chế độ `chained`.** Kết quả có 2 vertex: `Source: Numbers -> Origin label` và `Destination label -> Sink: Print to Std. Out`. Edge vẫn là `FORWARD`, nên `origin` vẫn bằng `destination`.
3. **Ở chế độ `unchained`, job có 8 subtask. Vì sao vẫn chỉ cần 2 slot?** Bốn vertex ở chung slot sharing group `default`. Mỗi slot giữ một subtask của mỗi vertex.

Câu 1 và 2 là dự đoán theo quy tắc. Sửa code, chạy `docker compose build jobmanager` rồi kiểm chứng bằng `flink-inspect.sh job`. [Bài 03 · Slot và parallelism](../03-slots-parallelism/README.md) · [Bài 09 · keyBy và state](../09-keyed-state/README.md)

## Kết thúc lab

```bash
docker compose down
```
