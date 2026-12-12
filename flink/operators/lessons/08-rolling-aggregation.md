# 08. sum, min, max, minBy, maxBy: aggregation dựng sẵn

[Mục lục](../README.md) · [← 07. reduce](07-reduce.md) · [09. Keyed state →](09-keyed-state.md)

> **Demo:** [RollingAggregationDemo.java](../src/main/java/learn/flink/operators/RollingAggregationDemo.java) · **Chạy:** `./run.sh RollingAggregationDemo --agg max` · **Thời gian:** 20 phút

## Bài toán

Ta muốn biết theo từng xe: tổng tốc độ, tốc độ thấp nhất, tốc độ cao nhất, và **reading nào** có tốc độ cao nhất. Viết `reduce` cho từng việc thì dài dòng. Flink có sẵn năm hàm cho các phép này.

Đầu vào, theo thứ tự:

| # | Reading |
| --- | --- |
| 1 | `bike-01 t=1000 speed=10` |
| 2 | `bike-01 t=2000 speed=30` |
| 3 | `bike-02 t=2500 speed=50` |
| 4 | `bike-01 t=3000 speed=20` |
| 5 | `bike-01 t=4000 speed=5` |

**Điều cần quan sát:** `max` và `maxBy` cho cùng tốc độ nhưng **khác timestamp**.

## Khái niệm

Năm hàm này là các `reduce` viết sẵn trên `KeyedStream`. Giống `reduce`, chúng phát kết quả sau mỗi record.

| Hàm | Kết quả |
| --- | --- |
| `sum("speed")` | Cộng dồn field `speed` |
| `min("speed")` | Giá trị `speed` nhỏ nhất |
| `max("speed")` | Giá trị `speed` lớn nhất |
| `minBy("speed")` | **Nguyên record** có `speed` nhỏ nhất |
| `maxBy("speed")` | **Nguyên record** có `speed` lớn nhất |

### Điểm hay nhầm: max và maxBy

- `max("speed")` chỉ đảm bảo field `speed` đúng. Các field khác như `timestamp` **giữ giá trị của record đầu tiên** của key. Kết quả có thể là một record "lai" không có trong dữ liệu thật.
- `maxBy("speed")` trả về đúng record có tốc độ lớn nhất, mọi field khớp nhau.

`min` và `minBy` khác nhau theo cùng cách. Cần biết reading nào đạt cực trị, luôn dùng bản `...By`.

### Chọn field: theo tên hay theo vị trí

- Với POJO như `Reading`, chọn field theo tên: `sum("speed")`. Chỉ dùng được vì `Reading` là POJO ([Reading là gì](../README.md#hai-file-dùng-chung-reading-và-perrecordwatermarks)).
- Với Tuple, chọn theo vị trí bắt đầu từ 0: `sum(1)` là cộng field `f1`.

## Đọc code

Mở [RollingAggregationDemo.java](../src/main/java/learn/flink/operators/RollingAggregationDemo.java):

- [Dòng 23–29](../src/main/java/learn/flink/operators/RollingAggregationDemo.java#L23-L29): năm reading, `keyBy` theo `deviceId`.
- [Dòng 32–39](../src/main/java/learn/flink/operators/RollingAggregationDemo.java#L32-L39): `switch` chọn hàm theo tham số `--agg`. Mỗi nhánh một dòng, ví dụ `byDevice.maxBy("speed")`.
- [Dòng 40](../src/main/java/learn/flink/operators/RollingAggregationDemo.java#L40): in kết quả với tiền tố là tên hàm.

## Chạy và đọc kết quả

```bash
./run.sh RollingAggregationDemo --agg max
./run.sh RollingAggregationDemo --agg maxBy
```

```text
max> bike-01 t=1000 speed=10          maxBy> bike-01 t=1000 speed=10
max> bike-01 t=1000 speed=30          maxBy> bike-01 t=2000 speed=30
max> bike-02 t=2500 speed=50          maxBy> bike-02 t=2500 speed=50
max> bike-01 t=1000 speed=30          maxBy> bike-01 t=2000 speed=30
max> bike-01 t=1000 speed=30          maxBy> bike-01 t=2000 speed=30
```

Nhìn dòng thứ hai: sau reading `t=2000 speed=30`, `max` in `t=1000 speed=30` còn `maxBy` in `t=2000 speed=30`. **Không có reading nào trong dữ liệu là `t=1000 speed=30`.** `max` lấy tốc độ 30 ghép với timestamp của record đầu tiên.

Kết quả của cả năm hàm, đã chạy thật:

| Reading vào | `sum` | `min` | `minBy` | `max` | `maxBy` |
| --- | --- | --- | --- | --- | --- |
| bike-01 t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=10 | t=1000 speed=10 |
| bike-01 t=2000 speed=30 | t=1000 speed=40 | t=1000 speed=10 | t=1000 speed=10 | **t=1000** speed=30 | t=2000 speed=30 |
| bike-02 t=2500 speed=50 | t=2500 speed=50 | t=2500 speed=50 | t=2500 speed=50 | t=2500 speed=50 | t=2500 speed=50 |
| bike-01 t=3000 speed=20 | t=1000 speed=60 | t=1000 speed=10 | t=1000 speed=10 | **t=1000** speed=30 | t=2000 speed=30 |
| bike-01 t=4000 speed=5 | t=1000 speed=65 | **t=1000** speed=5 | t=4000 speed=5 | **t=1000** speed=30 | t=2000 speed=30 |

Chữ đậm là record "lai". `sum` cũng giữ `t=1000` của record đầu: tổng tốc độ không gắn với một thời điểm cụ thể, nên timestamp đó không có ý nghĩa.

## Lỗi hay gặp

- **Dùng `max` rồi đọc field khác.** Đây là lỗi logic không báo lỗi nào: job chạy, số trông hợp lý, nhưng timestamp sai.
- **Chọn field theo tên trên class không phải POJO.** Nếu class thiếu constructor rỗng hoặc field không public, Flink không tìm được field `"speed"` và báo lỗi khi dựng graph.

## Thử thêm

Chạy lần lượt `--agg sum`, `--agg min`, `--agg minBy` và đối chiếu với bảng ở trên. Với `min`, ở dòng cuối, timestamp nào được giữ và vì sao?

<details>
<summary>Đáp án</summary>

`min` in `bike-01 t=1000 speed=5`: tốc độ 5 đúng là nhỏ nhất, nhưng timestamp 1000 là của record đầu tiên. Reading thật có tốc độ 5 là `t=4000`, đúng như `minBy` in ra.

</details>

## Tài liệu

- [KeyedStream Javadoc](https://nightlies.apache.org/flink/flink-docs-release-1.20/api/java/org/apache/flink/streaming/api/datastream/KeyedStream.html): mô tả `sum`, `min`, `minBy`, `max`, `maxBy`
- [Operators: Reduce](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#reduce)

[Mục lục](../README.md) · [← 07. reduce](07-reduce.md) · [09. Keyed state →](09-keyed-state.md)
