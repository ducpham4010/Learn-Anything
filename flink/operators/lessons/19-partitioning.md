# 19. Partitioning: record đi sang subtask nào

[Mục lục](../README.md) · [← 18. Join](18-joins.md) · [20. Async I/O →](20-async-io.md)

> **Demo:** [PartitioningDemo.java](../src/main/java/learn/flink/operators/PartitioningDemo.java) · **Chạy:** `./run.sh PartitioningDemo --strategy rescale | sort` · **Thời gian:** 30 phút

## Bài toán

Một bước xử lý có 2 subtask (upstream), bước kế tiếp có 4 subtask (downstream). Mỗi record của upstream phải đi sang **một** (hoặc nhiều) subtask downstream. Flink chọn thế nào, và ta can thiệp được không?

Hiểu điều này giúp bạn:

- Đọc được các cạnh `FORWARD`, `HASH`, `REBALANCE` trong Flink UI và execution plan.
- Biết vì sao một subtask bận còn subtask khác rảnh.
- Hiểu lỗi `Forward partitioning does not allow change of parallelism`.

Đầu vào: dãy số 1..8, đọc bởi 2 subtask upstream, mỗi subtask một nửa.

**Điều cần quan sát:** mỗi chiến lược gửi record từ upstream nào tới downstream nào.

## Khái niệm

**Partitioning** quyết định đường đi của record giữa hai bước. Record không bị sửa.

| Chiến lược | Code | Cách chia |
| --- | --- | --- |
| forward | `forward()` | Subtask i gửi cho subtask i. Hai bên phải cùng parallelism |
| rebalance | `rebalance()` | Chia vòng qua **mọi** subtask downstream, đều nhất |
| rescale | `rescale()` | Chia vòng trong **nhóm gần**: mỗi upstream chỉ gửi cho một phần downstream |
| shuffle | `shuffle()` | Ngẫu nhiên |
| broadcast | `broadcast()` | Mỗi record tới **tất cả** subtask downstream |
| global | `global()` | Mọi record tới subtask đầu tiên |
| keyBy | `keyBy(...)` | Theo hash của key ([bài 06](06-keyby.md)) |
| custom | `partitionCustom(partitioner, keySelector)` | Hàm của bạn trả về số thứ tự subtask |

**Mặc định khi không gọi gì:** cùng parallelism thì dùng forward, khác parallelism thì dùng rebalance.

```mermaid
flowchart LR
    subgraph rescale
        RU1["upstream 1/2"] --> RD1["downstream 1/4"]
        RU1 --> RD2["downstream 2/4"]
        RU2["upstream 2/2"] --> RD3["downstream 3/4"]
        RU2 --> RD4["downstream 4/4"]
    end
    subgraph rebalance
        BU1["upstream 1/2"] --> BD1["downstream 1/4"]
        BU1 --> BD2["downstream 2/4"]
        BU1 --> BD3["downstream 3/4"]
        BU1 --> BD4["downstream 4/4"]
        BU2["upstream 2/2"] --> BD1
        BU2 --> BD2
        BU2 --> BD3
        BU2 --> BD4
    end
```

Rescale có ít kết nối hơn rebalance: mỗi upstream chỉ nói chuyện với 2 downstream thay vì 4. Trên cluster lớn, điều này giảm số kết nối mạng.

### Forward và chaining

Forward là điều kiện để Flink **ghép hai bước chạy chung một thread** (operator chaining, [bài 00](00-job-skeleton.md#chạy-và-đọc-kết-quả)). Mọi chiến lược khác buộc record đi qua network buffer, và trên cluster thật là qua mạng. Mỗi chỗ đổi partitioning trong code là một ranh giới giữa các task trong Flink UI.

## Đọc code

Mở [PartitioningDemo.java](../src/main/java/learn/flink/operators/PartitioningDemo.java):

- [Dòng 35–36](../src/main/java/learn/flink/operators/PartitioningDemo.java#L35-L36): `fromSequence(1, 8)` với 2 subtask, rồi `TagUpstream` gắn số subtask upstream vào mỗi số: `(n, upstream)`.
- [Dòng 38–50](../src/main/java/learn/flink/operators/PartitioningDemo.java#L38-L50): `switch` chọn chiến lược theo `--strategy`. Mỗi nhánh một dòng, ví dụ `tagged.rescale()`.
- [Dòng 47](../src/main/java/learn/flink/operators/PartitioningDemo.java#L47): `partitionCustom((n, partitions) -> n % partitions, record -> record.f0)` gửi số `n` tới subtask `n % 4`, đếm từ 0.
- [Dòng 52–57](../src/main/java/learn/flink/operators/PartitioningDemo.java#L52-L57): downstream có 4 subtask, in `n=... từ upstream .../2`. Tiền tố `strategy:N>` cho biết downstream N nhận record.

## Chạy và đọc kết quả

Bốn subtask downstream in xen kẽ, nên thêm `| sort` để gom dòng theo subtask.

### rescale

```bash
./run.sh PartitioningDemo --strategy rescale | sort
```

```text
rescale:1> n=5 từ upstream 1/2
rescale:1> n=7 từ upstream 1/2
rescale:2> n=6 từ upstream 1/2
rescale:2> n=8 từ upstream 1/2
rescale:3> n=1 từ upstream 2/2
rescale:3> n=3 từ upstream 2/2
rescale:4> n=2 từ upstream 2/2
rescale:4> n=4 từ upstream 2/2
```

Upstream 1/2 chỉ gửi tới downstream 1 và 2; upstream 2/2 chỉ gửi tới 3 và 4. Upstream nào đọc nửa nào của dãy thay đổi giữa các lần chạy, nhưng cách chia theo nhóm thì cố định.

### rebalance

```bash
./run.sh PartitioningDemo --strategy rebalance | sort
```

```text
rebalance:1> n=2 từ upstream 2/2
rebalance:1> n=5 từ upstream 1/2
rebalance:2> n=3 từ upstream 2/2
rebalance:2> n=6 từ upstream 1/2
rebalance:3> n=4 từ upstream 2/2
rebalance:3> n=7 từ upstream 1/2
rebalance:4> n=1 từ upstream 2/2
rebalance:4> n=8 từ upstream 1/2
```

Mỗi downstream nhận từ **cả hai** upstream, mỗi downstream đúng 2 record. Mỗi upstream bắt đầu vòng chia ở một downstream ngẫu nhiên.

### Các chiến lược khác

| `--strategy` | Kết quả thật | Giải thích |
| --- | --- | --- |
| `none` | Mỗi downstream 2 record, từ cả hai upstream | Không gọi gì, parallelism 2 → 4 khác nhau nên Flink tự dùng rebalance |
| `shuffle` | Một lần chạy: downstream 1 nhận 4, downstream 2 nhận **0**, downstream 3 và 4 mỗi cái 2 | Ngẫu nhiên, không đảm bảo đều |
| `broadcast` | 32 dòng: mỗi số xuất hiện ở cả 4 downstream | 8 record × 4 subtask |
| `global` | Cả 8 record ở `global:1>` | Mọi thứ dồn về một subtask: dễ nghẽn |
| `keyBy` | `n % 3` bằng 0 và 1 cùng vào downstream 3, bằng 2 vào downstream 4; downstream 1, 2 rỗng | Chỉ 3 key cho 4 subtask, phân bố theo hash nên không đều ([bài 06](06-keyby.md)) |
| `custom` | `n=4, 8` → 1; `n=1, 5` → 2; `n=2, 6` → 3; `n=3, 7` → 4 | Đúng theo công thức `n % 4` (subtask đếm từ 0, tiền tố in đếm từ 1) |

### forward báo lỗi

```bash
./run.sh PartitioningDemo --strategy forward
```

```text
Exception in thread "main" java.lang.UnsupportedOperationException: Forward partitioning does not allow change of parallelism. Upstream operation: Tag upstream subtask-2 parallelism: 2, downstream operation: Downstream-4 parallelism: 4 You must use another partitioning strategy, such as broadcast, rebalance, shuffle or global.
```

Forward nghĩa là "subtask i gửi cho subtask i". Upstream có 2, downstream có 4, nên không ghép một-một được. Lỗi xảy ra khi dựng graph, và thông báo gợi ý các chiến lược thay thế.

## Khi nào dùng chiến lược nào

- **rebalance**: sau source bị lệch tải, ví dụ một partition Kafka có nhiều dữ liệu hơn các partition khác.
- **rescale**: muốn chia lại tải nhưng hạn chế số kết nối mạng.
- **broadcast**: dữ liệu nhỏ mà mọi subtask cần. Thường dùng broadcast state thay thế ([bài 17](17-broadcast-state.md)).
- **global**: hiếm khi dùng; mọi thứ dồn về một subtask.
- **keyBy**: khi cần state hoặc tính toán theo key. Đây là chiến lược hay gặp nhất.

## Lỗi hay gặp

- **Lỗi forward** khi đổi `setParallelism` của một bước mà code có gọi `.forward()` rõ ràng.
- **Không nhận ra chi phí mạng.** Mỗi lần đổi partitioning là một lần serialize và gửi record. Thêm `rebalance()` không cần thiết làm job chậm hơn.

## Thử thêm

Chạy `--strategy broadcast | wc -l` và `--strategy global | sort`. Đoán trước số dòng và tiền tố.

<details>
<summary>Đáp án</summary>

`broadcast` in 32 dòng: 8 số × 4 subtask. `global` in 8 dòng, tất cả đều có tiền tố `global:1>`.

</details>

## Tài liệu

- [Operators: Physical Partitioning](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#physical-partitioning)
- [Task chaining and resource groups](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/#task-chaining-and-resource-groups)

[Mục lục](../README.md) · [← 18. Join](18-joins.md) · [20. Async I/O →](20-async-io.md)
