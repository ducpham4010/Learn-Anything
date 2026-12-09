# 08 · Operator chaining và shuffle

Khi nhìn Flink UI, hai phép `map` trong code có thể hiện chung một vertex hoặc tách ra hai vertex. Bài này giữ parallelism 2 và chạy cùng 16 số ở ba chế độ để phân biệt **cách Flink ghép operator vào task** và **cách Flink chuyển record giữa subtasks**. [Mã ChainingJob](../_shared/src/main/java/learn/flink/advanced/ChainingJob.java) · [Kiến trúc các lab](../ARCHITECTURE.md)

## Chaining, forward và rebalance

| Khái niệm | Thay đổi điều gì | Cách nhận biết |
| --- | --- | --- |
| Operator chaining | Ghép các operator đủ điều kiện vào cùng task, chạy cùng thread cho một subtask | Nhiều tên operator nối trong một vertex |
| Forward | Record từ subtask i đi tới subtask i ở downstream khi parallelism phù hợp | `origin=i destination=i` |
| Rebalance | Phân phối record từ mỗi upstream subtask theo vòng tròn tới downstream subtasks | Một số dòng có `origin` khác `destination` |

Job luôn có hai phép map. `LabelOrigin` thêm chỉ số subtask ở map đầu, `LabelDestination` thêm chỉ số ở map sau. `disableOperatorChaining()` chỉ đổi cách ghép task. Chế độ `shuffle` gọi `rebalance()` giữa hai map, tạo ranh giới phân phối dữ liệu.

```mermaid
flowchart TD
    M0["Map đầu origin 0"] --> E["Edge giữa hai map"]
    M1["Map đầu origin 1"] --> E
    E --> F{"Kiểu phân phối?"}
    F -->|Forward| D0["Map sau giữ cùng chỉ số"]
    F -->|Rebalance| D1["Map sau nhận theo vòng tròn"]
```

Shuffle có thể phát sinh serialize, buffering và trao đổi qua mạng nếu hai task ở khác worker. Chaining giúp các bước liền kề chuyển record trực tiếp khi đủ điều kiện. Một job vẫn có thể sử dụng hai slot ở p=2 dù graph có bốn vertex nếu các vertex chia sẻ slot. [Task Chaining and Resource Groups](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#task-chaining-and-resource-groups)

## Thực hành

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi UI có hai slots. Submit từng dòng và chờ **FINISHED** trước khi submit job kế tiếp.

```bash
bash ../_shared/flink-job.sh run ChainingJob 2 --mode chained
bash ../_shared/flink-job.sh run ChainingJob 2 --mode unchained
bash ../_shared/flink-job.sh run ChainingJob 2 --mode shuffle
docker compose logs taskmanager | grep 'destination='
```

| Chế độ | Graph và log cần đối chiếu |
| --- | --- |
| `chained` | Các map có thể ở chung vertex với bước liền kề. `origin` bằng `destination` |
| `unchained` | Từng bước thành vertex riêng. Edge vẫn forward, nên `origin` bằng `destination` |
| `shuffle` | `rebalance()` tạo ranh giới giữa hai map. Một số dòng có `origin` khác `destination` |

Operator chaining ghép công việc vào cùng một task thread. Slot sharing cho phép nhiều task cùng nằm trong một slot. Khi disable chaining, các task tách riêng vẫn có thể dùng hai slot nếu chúng cùng group.

**Tự làm.** Thay `rebalance()` bằng `keyBy(...)` trên một key lấy từ label. Giải thích vì sao `rebalance` phân phối vòng tròn còn `keyBy` giữ tính nhất quán theo khóa.

## Đối chiếu số vertex và record

| Chế độ | Số vertex trong lần chạy tham chiếu | Quan sát trong log |
| --- | ---: | --- |
| `chained` | 1 | Hai index giống nhau |
| `unchained` | 4 | Hai index vẫn giống nhau, vì edge vẫn forward |
| `shuffle` | 2 | Có record đổi index ở giữa hai map |

Mỗi lần vẫn phải phát 16 kết quả. Nếu nhiều log trộn vào nhau, so theo timestamp submit và tên job trên UI. Nếu chỉ nhìn slot count, cả ba lần có thể trông giống nhau. Kết hợp graph với `origin/destination` mới xác nhận được routing. Chỉ số subtask bắt đầu từ 0. Tiền tố của print sink có thể đánh số biểu diễn từ 1. [Bài 07 · Slot và parallelism](../07-slots-parallelism/README.md)

## Kết thúc lab

```bash
docker compose down
```
