# 08 · union nhiều DataStream

Hai vùng gửi readings về cùng pipeline. Bài này giữ thông tin vùng và đưa từng record của hai nguồn vào một DataStream chung. Bạn sẽ kiểm tra **kiểu phải giống nhau**, **số record sau khi gộp** và **giới hạn về thứ tự giữa hai nguồn**. [Mã UnionJob](../_shared/src/main/java/learn/flink/advanced/UnionJob.java) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Gộp nhiều DataStream cùng kiểu và kiểm tra số record sau khi gộp.
- Giải thích vì sao `union` không đảm bảo thứ tự giữa các nguồn.
- Đọc đồ thị khi một operator nhận nhiều input.

## Gộp ở lớp stream sau khi chuẩn hóa schema

`LabelReading` tách chuỗi CSV, chuyển speed sang `Integer` và gắn tên vùng. Cả hai nhánh tạo cùng kiểu `DataStream<Tuple3<String, String, Integer>>`. Sau đó `north.union(south)` tạo stream chứa record của cả hai. `union` giữ từng record và không đặt quy tắc sắp xếp toàn cục theo nguồn, event time hay device ID.

```mermaid
flowchart TD
    N["North input: 2 dòng CSV"] --> N1["Normalize north: thêm vùng north"]
    S["South input: 2 dòng CSV"] --> S1["Normalize south: thêm vùng south"]
    N1 -->|"union"| O["Print sink nhận cả bốn Tuple3"]
    S1 -->|"union"| O
```

| Nguồn | CSV | Sau chuẩn hóa |
| --- | --- | --- |
| North | `bike-01,10` | `(north,bike-01,10)` |
| North | `bike-02,20` | `(north,bike-02,20)` |
| South | `bike-01,10` | `(south,bike-01,10)` |
| South | `bike-03,30` | `(south,bike-03,30)` |

Hai dòng `bike-01,10` mô tả hai input qua hai vùng. Nếu nghiệp vụ xem đó là cùng một sự kiện, cần thêm khóa dedup đủ chi tiết và quy tắc giữ state. Trong stream có gán event time, downstream còn phải theo dõi watermark từ các kênh hoạt động của hai nguồn trước khi đóng cửa sổ. [DataStream Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/) · [Bài 11 · Watermark](../11-watermarks/README.md)

## Job này trên runtime

Kết quả đo với p=1 có **ba vertex**, không phải một:

```text
Source: North input -> Normalize north
Source: South input -> Normalize south
Sink: Print to Std. Out
```

`union` không tạo operator mới. Nó nối hai edge vào cùng một sink. Sink có **hai input**, nên không thỏa điều kiện "downstream chỉ có một input" để chain, và trở thành vertex riêng. Job có 3 subtask, 3 thread, nhưng chỉ cần 1 slot nhờ slot sharing. Hai nguồn chạy trên hai thread độc lập và gửi record vào buffer của sink. Vì vậy thứ tự giữa record north và south phụ thuộc thời điểm mỗi thread phát, không cố định giữa các lần chạy. [Bài 04 · Điều kiện chain](../04-chaining-shuffle/README.md)

## Thực hành

```bash
cd flink-advanced/08-union
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi TaskManager đăng ký. Submit, đợi job `FINISHED` rồi kiểm tra log.

```bash
bash ../_shared/flink-job.sh run UnionJob 1
docker compose logs taskmanager | grep 'merged>'
```

Kết quả gồm **bốn dòng**, trong đó có cả `(north,bike-01,10)` và `(south,bike-01,10)`. Thứ tự giữa các nguồn phụ thuộc vào lịch sử phát record của từng input. Mở graph và xem hai nhánh hội tụ về một sink.

**Tự thử.** Thêm nguồn thứ ba cũng phát `bike-01,10`, normalize và đổi thành `north.union(south, third)`. Kết quả có năm dòng. Nếu mục đích là deduplicate giữa các nguồn, xác định khóa nhận diện record rồi áp dụng keyed state như [bài 09](../09-keyed-state/README.md).

## Đối chiếu tập record từ hai nguồn

Lọc log của một lần submit và đối chiếu đủ bốn tuple trong bảng. Nếu hai lượt chạy có thứ tự khác nhưng tập record giống nhau, hành vi đó phù hợp với hai input được xử lý độc lập. Nếu chỉ có output một vùng, mở graph để xác nhận có đủ hai nhánh và kiểm tra Exceptions hoặc log của source.

**Tự kiểm tra.** Nếu một nhánh giữ speed là `String` còn nhánh kia dùng `Integer`, hãy chọn một schema chung và chuyển đổi trước khi gọi `union`. Nếu thêm nguồn thứ ba cung cấp một tuple cùng kiểu, tổng số record tăng thêm một.

## Kết thúc lab

```bash
docker compose down
```
