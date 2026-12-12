# 18. Join: window join, interval join và coGroup

[Mục lục](../README.md) · [← 17. Broadcast state](17-broadcast-state.md) · [19. Partitioning →](19-partitioning.md)

> **Demo:** [WindowJoinDemo.java](../src/main/java/learn/flink/operators/WindowJoinDemo.java), [IntervalJoinDemo.java](../src/main/java/learn/flink/operators/IntervalJoinDemo.java), [CoGroupDemo.java](../src/main/java/learn/flink/operators/CoGroupDemo.java) · **Thời gian:** 40 phút

## Bài toán

Một cửa hàng có hai stream: đơn hàng (order) và thanh toán (payment). Ta muốn ghép mỗi order với payment của nó để biết đơn nào đã trả tiền, trả bằng gì, và **đơn nào chưa trả**.

Trong database, đây là một câu `JOIN` đơn giản. Với stream thì khó hơn: cả hai bên không bao giờ hết, nên phải trả lời "**chờ payment bao lâu**".

Ba demo dùng chung dữ liệu:

| Order | Payment | Khoảng cách |
| --- | --- | --- |
| `o-1` t=1000 amount=100 | `o-1` t=2000 card | 1 giây |
| `o-2` t=3000 amount=50 | `o-2` t=11000 cash | 8 giây, **qua mốc 10 giây** |
| `o-3` t=12000 amount=70 | `o-3` t=13000 card | 1 giây |

`Order` và `Payment` là Java `record`, khai báo ở [WindowJoinDemo.java dòng 21–25](../src/main/java/learn/flink/operators/WindowJoinDemo.java#L21-L25). Flink 1.20 xử lý `record` như POJO.

**Điều cần quan sát:** `o-2` được ghép ở cách nào và bị bỏ ở cách nào.

## Khái niệm

| | Window join | Interval join | coGroup |
| --- | --- | --- | --- |
| Ý tưởng | Ghép cặp cùng key trong **cùng window** cố định | Ghép khi payment nằm trong **khoảng thời gian tính từ order** | Như window join, nhưng nhận **toàn bộ** hai bên kể cả khi một bên rỗng |
| Code | `a.join(b).where(..).equalTo(..).window(..).apply(..)` | `a.keyBy(..).intervalJoin(b.keyBy(..)).between(lo, hi).process(..)` | `a.coGroup(b).where(..).equalTo(..).window(..).apply(..)` |
| Kiểu SQL tương đương | `INNER JOIN` | `INNER JOIN` với điều kiện thời gian | `LEFT`, `RIGHT` hoặc `FULL OUTER JOIN` |
| Khi nào phát | Khi window đóng | Ngay khi bên thứ hai tới | Khi window đóng |

`where(...)` lấy key của stream thứ nhất, `equalTo(...)` lấy key của stream thứ hai. Hai record được ghép khi hai key bằng nhau.

Cả ba cần **event time và watermark trên cả hai stream** ([bài 10](10-watermark.md)). Watermark của bước join là watermark **nhỏ hơn** trong hai đầu vào: một stream chậm làm join chờ.

## Window join

### Đọc code

[WindowJoinDemo.java dòng 44–51](../src/main/java/learn/flink/operators/WindowJoinDemo.java#L44-L51):

```java
orders.join(payments)
        .where(order -> order.orderId())          // key của order
        .equalTo(payment -> payment.orderId())    // key của payment
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
        .apply((order, payment) -> ...)            // gọi cho mỗi cặp ghép được
```

### Chạy

```bash
./run.sh WindowJoinDemo
```

```text
joined> o-1 amount=100 paid by card (order t=1000, payment t=2000)
joined> o-3 amount=70 paid by card (order t=12000, payment t=13000)
```

`o-2` **không có** trong kết quả. Order `o-2` ở t=3000 thuộc window `[0, 10000)`, payment ở t=11000 thuộc window `[10000, 20000)`. Window join chỉ ghép trong cùng window, nên hai record cách nhau 8 giây vẫn không gặp được nhau, chỉ vì nằm hai bên mốc 10 giây.

## Interval join

### Đọc code

[IntervalJoinDemo.java dòng 42–51](../src/main/java/learn/flink/operators/IntervalJoinDemo.java#L42-L51):

```java
orders.keyBy(order -> order.orderId())
        .intervalJoin(payments.keyBy(payment -> payment.orderId()))
        .between(Duration.ZERO, Duration.ofSeconds(10))
        .process(new ProcessJoinFunction<Order, Payment, String>() { ... })
```

`between(lower, upper)` nghĩa là ghép khi:

```text
order.timestamp + lower  ≤  payment.timestamp  ≤  order.timestamp + upper
```

Ở đây là "payment tới trong vòng 0 tới 10 giây sau order". Mỗi order có **khoảng chờ riêng**, không phụ thuộc mốc 10 giây cố định.

### Chạy

```bash
./run.sh IntervalJoinDemo
```

```text
joined> o-1 amount=100 paid by card sau 1000 ms
joined> o-2 amount=50 paid by cash sau 8000 ms
joined> o-3 amount=70 paid by card sau 1000 ms
```

`o-2` được ghép: payment ở 11000 nằm trong `[3000, 13000]`. Interval join phù hợp với câu hỏi kiểu "sự kiện B xảy ra trong X phút sau sự kiện A".

## coGroup

### Đọc code

[CoGroupDemo.java dòng 42–47](../src/main/java/learn/flink/operators/CoGroupDemo.java#L42-L47) có cùng chuỗi gọi với window join, chỉ đổi `join` thành `coGroup`. Khác biệt nằm ở function, [dòng 54–71](../src/main/java/learn/flink/operators/CoGroupDemo.java#L54-L71):

```java
void coGroup(Iterable<Order> orders, Iterable<Payment> payments, Collector<String> out)
```

Với mỗi key trong mỗi window, hàm được gọi **một lần** với toàn bộ order và toàn bộ payment của key đó. Một trong hai có thể rỗng. Join chỉ gọi hàm cho các cặp ghép được, nên không bao giờ thấy phía rỗng.

### Chạy

```bash
./run.sh CoGroupDemo
```

```text
cogroup> o-1 t=1000 paid by card
cogroup> o-2 t=3000 chưa có payment trong window
cogroup> o-3 t=12000 paid by card
cogroup> o-2 payment t=11000 không có order trong window
```

| Window | Key | Orders | Payments | Kết quả |
| --- | --- | --- | --- | --- |
| `[0, 10000)` | o-1 | 1 | 1 | Đã thanh toán |
| `[0, 10000)` | o-2 | 1 | **0** | Chưa thanh toán: thông tin join bỏ mất |
| `[10000, 20000)` | o-3 | 1 | 1 | Đã thanh toán |
| `[10000, 20000)` | o-2 | **0** | 1 | Payment không có order: thông tin join cũng bỏ mất |

coGroup vẫn bị mốc window cắt như window join, nhưng nó **cho bạn biết** phía nào thiếu, để xử lý tiếp.

## Chọn cách nào

- Gom theo khung giờ cố định, ví dụ báo cáo mỗi phút: **window join**.
- "B xảy ra trong khoảng X sau A", ví dụ thanh toán trong 15 phút sau khi đặt: **interval join**.
- Cần biết bản ghi không có cặp, ví dụ đơn chưa thanh toán: **coGroup**.
- Logic phức tạp hơn, như chờ có giới hạn, nhiều bước: tự viết bằng `connect` + `KeyedCoProcessFunction` với state và timer ([bài 16](16-connect.md), [11](11-timer.md)).

## Lỗi hay gặp

- **Quên gán event time cho một trong hai stream.** Join theo event time cần watermark ở **cả hai** đầu vào.
- **Một stream không có dữ liệu.** Watermark của join là watermark nhỏ hơn của hai bên, nên một bên im lặng làm join không bao giờ phát.
- **Interval quá rộng.** Interval join giữ mọi record trong khoảng chờ trong state. Khoảng 1 ngày với lưu lượng lớn tốn rất nhiều bộ nhớ.

## Thử thêm

1. Trong [IntervalJoinDemo.java dòng 44](../src/main/java/learn/flink/operators/IntervalJoinDemo.java#L44), đổi khoảng thành `Duration.ofSeconds(5)`. Order nào bị mất?
2. Trong [WindowJoinDemo.java dòng 47](../src/main/java/learn/flink/operators/WindowJoinDemo.java#L47), đổi window thành 20 giây. `o-2` có được ghép không?

<details>
<summary>Đáp án</summary>

1. `o-2` bị mất vì payment tới sau 8 giây, vượt khoảng 5 giây:

   ```text
   joined> o-1 amount=100 paid by card sau 1000 ms
   joined> o-3 amount=70 paid by card sau 1000 ms
   ```

2. Có. Với window `[0, 20000)`, cả ba order và payment cùng một window. Thứ tự in có thể khác thứ tự order:

   ```text
   joined> o-1 amount=100 paid by card (order t=1000, payment t=2000)
   joined> o-3 amount=70 paid by card (order t=12000, payment t=13000)
   joined> o-2 amount=50 paid by cash (order t=3000, payment t=11000)
   ```

   Nhưng một order ở t=19000 với payment ở t=21000 lại bị cắt. Đổi độ dài window chỉ dời vấn đề đi chỗ khác; interval join mới giải quyết tận gốc.

</details>

## Tài liệu

- [Joining: Window Join và Interval Join](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/joining/)
- [Operators: Window CoGroup](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#window-cogroup)

[Mục lục](../README.md) · [← 17. Broadcast state](17-broadcast-state.md) · [19. Partitioning →](19-partitioning.md)
