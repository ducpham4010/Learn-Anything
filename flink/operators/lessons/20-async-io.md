# 20. Async I/O: gọi dịch vụ ngoài mà không chặn job

[Mục lục](../README.md) · [← 19. Partitioning](19-partitioning.md)

> **Demo:** [AsyncIoDemo.java](../src/main/java/learn/flink/operators/AsyncIoDemo.java) · **Chạy:** `./run.sh AsyncIoDemo --mode unordered` · **Thời gian:** 30 phút

## Bài toán

Với mỗi reading, ta cần tra tên chủ xe từ một dịch vụ bên ngoài, như database hay HTTP API. Mỗi lần tra mất từ vài chục tới vài trăm mili giây, và đôi khi dịch vụ treo.

Nếu gọi trong `map` ([bài 01](01-map.md)), thread của subtask **đứng chờ** từng lần gọi. Một lần tra 300 ms nghĩa là tối đa khoảng 3 record mỗi giây trên mỗi subtask. Thread chủ yếu ngồi chờ mạng, không làm gì.

Demo giả lập dịch vụ có độ trễ khác nhau:

| Xe | Thời gian tra | Ghi chú |
| --- | --- | --- |
| `bike-01` | 600 ms | |
| `bike-02` | 300 ms | |
| `bike-03` | 50 ms | |
| `bike-04` | 2000 ms | Chậm hơn timeout 1 giây |

**Điều cần quan sát:** thứ tự kết quả ở hai chế độ, và chuyện gì xảy ra với `bike-04`.

## Khái niệm

**Async I/O** cho phép một subtask gửi **nhiều** request cùng lúc mà không chờ từng cái. Khi request nào xong, kết quả được phát ra.

```mermaid
sequenceDiagram
    participant F as Subtask
    participant S as Dịch vụ ngoài
    F->>S: tra bike-01
    F->>S: tra bike-02
    F->>S: tra bike-03
    F->>S: tra bike-04
    S-->>F: bike-03 sau 50 ms
    S-->>F: bike-02 sau 300 ms
    S-->>F: bike-01 sau 600 ms
    Note over F: bike-04 quá 1 giây: gọi timeout()
```

| Thành phần | Ý nghĩa |
| --- | --- |
| `RichAsyncFunction<IN, OUT>` | Function bạn viết, có `open`, `close` như rich function ([bài 04](04-rich-function.md)) |
| `asyncInvoke(input, resultFuture)` | Gửi request rồi **trả về ngay**. Khi có kết quả, gọi `resultFuture.complete(...)` |
| `timeout(input, resultFuture)` | Được gọi khi request quá thời gian cho phép |
| `AsyncDataStream.unorderedWait(...)` | Phát kết quả **ngay khi xong**, thứ tự có thể khác đầu vào |
| `AsyncDataStream.orderedWait(...)` | Phát kết quả **đúng thứ tự đầu vào**: kết quả nhanh phải chờ kết quả chậm phía trước |
| `timeout` | Thời gian tối đa cho một request, demo là 1 giây |
| `capacity` | Số request đang chờ tối đa trên mỗi subtask, demo là 10 |

## Đọc code

Mở [AsyncIoDemo.java](../src/main/java/learn/flink/operators/AsyncIoDemo.java):

- [Dòng 44–45](../src/main/java/learn/flink/operators/AsyncIoDemo.java#L44-L45): `orderedWait` hoặc `unorderedWait` với `(stream, function, 1, TimeUnit.SECONDS, 10)`: timeout 1 giây, capacity 10.
- [Dòng 62–65](../src/main/java/learn/flink/operators/AsyncIoDemo.java#L62-L65): `open()` tạo thread pool, giả lập client bất đồng bộ của database hay HTTP.
- [Dòng 68–76](../src/main/java/learn/flink/operators/AsyncIoDemo.java#L68-L76): `asyncInvoke` chạy lời gọi chậm trên thread pool bằng `CompletableFuture.supplyAsync(...)`. `.thenAccept(... resultFuture.complete(...))` gửi kết quả cho Flink khi xong. Method trả về ngay, không chờ.
- [Dòng 79–82](../src/main/java/learn/flink/operators/AsyncIoDemo.java#L79-L82): `timeout()` phát giá trị dự phòng `của ?`. Không ghi đè method này thì timeout làm **job thất bại**.
- [Dòng 85–87](../src/main/java/learn/flink/operators/AsyncIoDemo.java#L85-L87): `close()` tắt thread pool.

## Chạy và đọc kết quả

```bash
./run.sh AsyncIoDemo --mode unordered
./run.sh AsyncIoDemo --mode ordered
```

| `unordered` | `ordered` |
| --- | --- |
| `bike-03 của Chi (lookup 50 ms)` | `bike-01 của An (lookup 600 ms)` |
| `bike-02 của Binh (lookup 300 ms)` | `bike-02 của Binh (lookup 300 ms)` |
| `bike-01 của An (lookup 600 ms)` | `bike-03 của Chi (lookup 50 ms)` |
| `bike-04 của ? (timeout sau 1000 ms)` | `bike-04 của ? (timeout sau 1000 ms)` |

- **unordered**: kết quả ra theo thứ tự request xong: 50, 300, 600 ms, rồi timeout ở 1000 ms.
- **ordered**: kết quả ra đúng thứ tự đầu vào. `bike-03` xong sau 50 ms nhưng phải chờ `bike-01` và `bike-02` phát trước.
- **`bike-04`**: dịch vụ cần 2 giây, vượt timeout 1 giây, nên Flink gọi `timeout()` và phát giá trị dự phòng.

Cả bốn request chạy **song song**, nên cả job xong trong khoảng 1 giây (chờ timeout), thay vì 600 + 300 + 50 + 2000 ms nếu gọi lần lượt trong `map`.

### Chọn ordered hay unordered

- **unordered**: độ trễ thấp nhất. Dùng khi thứ tự không quan trọng.
- **ordered**: giữ thứ tự nhưng một request chậm làm mọi kết quả phía sau chờ theo.
- Với event time, cả hai chế độ đều không cho kết quả vượt qua watermark. Thứ tự giữa hai watermark mới có thể đổi trong chế độ unordered.

## Lỗi hay gặp

- **Dùng client đồng bộ trong `asyncInvoke`.** Gọi trực tiếp JDBC hay HTTP blocking bên trong `asyncInvoke` làm thread của subtask chờ, mất hết lợi ích. Dùng client bất đồng bộ thật, hoặc đẩy lời gọi sang thread pool riêng như demo.
- **Không ghi đè `timeout()`.** Mặc định timeout ném exception và job restart. Một dịch vụ chậm có thể làm job restart liên tục.
- **Capacity quá nhỏ hoặc quá lớn.** Capacity 1 làm async thành tuần tự. Capacity quá lớn có thể làm quá tải dịch vụ ngoài và tốn bộ nhớ.

## Thử thêm

Đổi capacity từ `10` thành `1` ở nhánh `unordered`, [dòng 45](../src/main/java/learn/flink/operators/AsyncIoDemo.java#L45). Thứ tự kết quả thay đổi thế nào?

<details>
<summary>Đáp án</summary>

Kết quả ra đúng thứ tự đầu vào, dù đang ở chế độ unordered:

```text
unordered> bike-01 của An (lookup 600 ms)
unordered> bike-02 của Binh (lookup 300 ms)
unordered> bike-03 của Chi (lookup 50 ms)
unordered> bike-04 của ? (timeout sau 1000 ms)
```

Capacity 1 nghĩa là mỗi lúc chỉ có một request đang chờ; request sau chỉ được gửi khi request trước xong. Không còn song song, và job chậm như gọi trong `map`.

</details>

## Tài liệu

- [Async I/O for External Data Access](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/asyncio/)

---

Đây là bài cuối. Quay lại [mục lục](../README.md#áp-dụng-đọc-telemetryjob-từng-dòng) để áp dụng những gì đã học vào việc đọc `TelemetryJob` từng dòng, và làm phần [tự kiểm tra cuối khóa](../README.md#tự-kiểm-tra-cuối-khóa).

[Mục lục](../README.md) · [← 19. Partitioning](19-partitioning.md)
