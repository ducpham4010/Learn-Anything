# 15. union: gộp nhiều stream cùng kiểu

[Mục lục](../README.md) · [← 14. Late data](14-late-data.md) · [16. connect →](16-connect.md)

> **Demo:** [UnionDemo.java](../src/main/java/learn/flink/operators/UnionDemo.java) · **Chạy:** `./run.sh UnionDemo` · **Thời gian:** 15 phút

## Bài toán

Dữ liệu xe đạp, xe scooter và xe tải tới từ ba nguồn khác nhau, nhưng cùng định dạng `Reading`. Ta muốn xử lý chung bằng một pipeline thay vì viết ba lần.

| Nguồn | Reading |
| --- | --- |
| Bikes | `bike-01 t=1000`, `bike-02 t=2000` |
| Scooters | `scooter-01 t=1500`, `scooter-02 t=2500` |
| Trucks | `truck-01 t=1200` |

**Điều cần quan sát:** thứ tự record sau khi gộp có giống nhau giữa các lần chạy không.

## Khái niệm

`union` gộp nhiều stream **cùng kiểu** thành một stream. Không ghép cặp, không sửa record, chỉ đổ chung vào một dòng.

```java
DataStream<T> all = a.union(b, c, ...);   // a, b, c đều là DataStream<T>
```

```mermaid
flowchart LR
    B["Bikes<br/>DataStream of Reading"] --> U(("union"))
    S["Scooters<br/>DataStream of Reading"] --> U
    T["Trucks<br/>DataStream of Reading"] --> U
    U --> P["print all"]
```

Về thứ tự:

- Thứ tự **trong** mỗi nguồn được giữ: `bike-01` luôn trước `bike-02`.
- Thứ tự **giữa** các nguồn không được đảm bảo. Các nguồn chạy song song, record của nguồn nào tới trước thì ra trước.

`union` không phải một bước tính toán riêng. Trong Flink UI, bạn không thấy ô "union"; bước nhận phía sau đơn giản là có nhiều đầu vào.

## Đọc code

Mở [UnionDemo.java](../src/main/java/learn/flink/operators/UnionDemo.java):

- [Dòng 21–28](../src/main/java/learn/flink/operators/UnionDemo.java#L21-L28): ba source, mỗi source là một `DataStream<Reading>`.
- [Dòng 30](../src/main/java/learn/flink/operators/UnionDemo.java#L30): `bikes.union(scooters, trucks)` gộp cả ba, rồi in với tiền tố `all`.

## Chạy và đọc kết quả

```bash
./run.sh UnionDemo
```

Chạy hai lần. Hai lần chạy thật cho hai thứ tự khác nhau:

```text
# Lần 1                                # Lần 2
all> truck-01 t=1200 speed=60          all> bike-01 t=1000 speed=10
all> bike-01 t=1000 speed=10           all> bike-02 t=2000 speed=20
all> bike-02 t=2000 speed=20           all> scooter-01 t=1500 speed=15
all> scooter-01 t=1500 speed=15        all> scooter-02 t=2500 speed=25
all> scooter-02 t=2500 speed=25        all> truck-01 t=1200 speed=60
```

- Luôn đủ 5 record, không trùng, không mất.
- `bike-01` luôn trước `bike-02`, `scooter-01` luôn trước `scooter-02`.
- Vị trí của `truck-01` thay đổi. Lần 1 nó ra đầu tiên dù timestamp 1200 lớn hơn `bike-01` 1000. `union` không sắp xếp theo thời gian.

## Lỗi hay gặp

**Gộp stream khác kiểu.** Thử thêm một `DataStream<String>` vào `union` ở [dòng 30](../src/main/java/learn/flink/operators/UnionDemo.java#L30):

```java
bikes.union(scooters, trucks, env.fromData("not-a-reading")).print("all");
```

Code không biên dịch được:

```text
[ERROR] UnionDemo.java:[30,14] method union in class org.apache.flink.streaming.api.datastream.DataStream<T> cannot be applied to given types;
  required: org.apache.flink.streaming.api.datastream.DataStream<learn.flink.operators.Reading>[]
  found:    ...DataStream<learn.flink.operators.Reading>,...DataStream<learn.flink.operators.Reading>,...DataStreamSource<java.lang.String>
```

Muốn xử lý chung hai stream khác kiểu, dùng `connect` ([bài 16](16-connect.md)), hoặc `map` cả hai về cùng một kiểu trước khi `union`.

**Dựa vào thứ tự giữa các nguồn.** Viết logic kiểu "record trước luôn là của nguồn A" sẽ sai ngẫu nhiên. Cần thứ tự theo thời gian thì dùng event time với window hoặc timer.

## Trong code thật

[TelemetryJob dòng 96](../../src/main/java/learn/flink/TelemetryJob.java#L96) gộp ba nhánh kết quả `runningCounts`, `windowResults`, `lateReadings`, cùng kiểu `String`, để ghi chung vào một Kafka sink.

## Thử thêm

Đoán: `bikes.union(bikes)` in ra bao nhiêu record?

<details>
<summary>Đáp án</summary>

4 record: mỗi reading của `bikes` xuất hiện hai lần. `union` không loại trùng. Muốn loại trùng phải tự làm, ví dụ `keyBy` theo ID rồi dùng state ghi nhớ ID đã thấy ([bài 09](09-keyed-state.md)).

</details>

## Tài liệu

- [Operators: Union](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#union)

[Mục lục](../README.md) · [← 14. Late data](14-late-data.md) · [16. connect →](16-connect.md)
