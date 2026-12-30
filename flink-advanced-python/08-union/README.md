# 08 · union nhiều DataStream

Hai vùng gửi readings về cùng pipeline. Bài này giữ thông tin vùng và đưa từng record của hai nguồn vào một DataStream chung. Bạn sẽ kiểm tra **kiểu phải giống nhau**, **số record sau khi gộp** và **giới hạn về thứ tự giữa hai nguồn**. [Mã union_streams.py](../_shared/jobs/union_streams.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Gộp nhiều DataStream cùng kiểu và kiểm tra số record sau khi gộp.
- Giải thích vì sao `union` không đảm bảo thứ tự giữa các nguồn.
- Đọc đồ thị khi một operator nhận nhiều input.

## Gộp ở lớp stream sau khi chuẩn hóa schema

```python
READING = Types.TUPLE([Types.STRING(), Types.STRING(), Types.INT()])

def label_reading(region):
    def label(line):
        device, speed = line.split(",", 1)
        return region, device, int(speed)
    return label

north.union(south).print("merged")
```

`label_reading("north")` trả về một hàm map nhớ sẵn tên vùng. Cả hai nhánh khai báo cùng `output_type=READING`. `union` chỉ gộp được các stream **cùng kiểu**, và kiểu ở đây là kiểu bạn khai báo cho Flink, không phải kiểu Python của giá trị. `union` giữ từng record và không sắp xếp theo nguồn, event time hay device ID.

```mermaid
flowchart TD
    N["North input: 2 dòng CSV"] --> N1["Normalize north: thêm vùng north"]
    S["South input: 2 dòng CSV"] --> S1["Normalize south: thêm vùng south"]
    N1 -->|"union"| O["Print sink nhận cả bốn tuple"]
    S1 -->|"union"| O
```

| Nguồn | CSV | Sau chuẩn hóa |
| --- | --- | --- |
| North | `bike-01,10` | `(north,bike-01,10)` |
| North | `bike-02,20` | `(north,bike-02,20)` |
| South | `bike-01,10` | `(south,bike-01,10)` |
| South | `bike-03,30` | `(south,bike-03,30)` |

Hai dòng `bike-01,10` là hai input qua hai vùng. Nếu nghiệp vụ xem đó là cùng một sự kiện, cần thêm khóa dedup và state. Với stream có event time, downstream còn phải theo dõi watermark của cả hai nguồn. [Bài 11 · Watermark](../11-watermarks/README.md)

## Job này trên runtime

Với p=1, job có **ba vertex**, không phải một:

```text
Source: North input -> Normalize north
Source: South input -> Normalize south
Sink: Print to Std. Out
```

`union` không tạo operator mới. Nó nối hai edge vào cùng một sink. Sink có **hai input** nên không chain được, và trở thành vertex riêng. Job có 3 subtask, 3 thread JVM, nhưng chỉ cần 1 slot nhờ slot sharing, và vì chung một slot nên hai hàm `label` chạy trong cùng một Python worker. Hai nguồn chạy trên hai thread độc lập, nên thứ tự giữa record north và south không cố định giữa các lần chạy. [Bài 04 · Điều kiện chain](../04-chaining-shuffle/README.md)

## Thực hành

```bash
cd flink-advanced-python/08-union
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi TaskManager đăng ký. Submit, đợi job `FINISHED` rồi kiểm tra log.

```bash
bash ../_shared/flink-job.sh run union_streams 1
docker compose logs taskmanager | grep 'merged>'
```

Kết quả gồm **bốn dòng**, trong đó có cả `(north,bike-01,10)` và `(south,bike-01,10)`. Mở graph và xem hai nhánh hội tụ về một sink.

**Tự thử.** Thêm nguồn thứ ba cũng phát `bike-01,10`, chuẩn hóa với `label_reading("west")` và đổi thành `north.union(south, west)`. Kết quả có năm dòng.

## Đối chiếu tập record từ hai nguồn

Lọc log của một lần submit và đối chiếu đủ bốn tuple trong bảng. Nếu hai lượt chạy có thứ tự khác nhưng tập record giống nhau, hành vi đó đúng. Nếu chỉ có output một vùng, mở graph để xác nhận có đủ hai nhánh và xem tab **Exceptions**.

**Tự kiểm tra: hai nhánh khác kiểu.** Khai báo nhánh south với trường cuối là `Types.STRING()` rồi submit. Lỗi hiện ngay ở terminal, trước khi có job:

```text
IllegalArgumentException: Cannot union streams of different types: Java Tuple3<String, String, Integer> and Java Tuple3<String, String, String>
```

Hãy chọn một schema chung và chuyển đổi trước khi gọi `union`.

## Kết thúc lab

```bash
docker compose down
```
