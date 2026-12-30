# 13 · Kafka partition, offset và consumer group

Bài này theo dõi một record từ Kafka đến Flink và trở lại Kafka. Hai thí nghiệm chính là **job mới đọc tiếp bằng committed offset** và **bốn source subtask đọc một topic ba partition**. [Mã kafka_copy.py](../_shared/jobs/kafka_copy.py) · [Kiến trúc và thuật ngữ](../ARCHITECTURE.md)

**Sau bài này, bạn làm được:**

- Phân biệt offset của record, offset đã commit của consumer group và vị trí đọc trong snapshot.
- Lấy partition và offset của record trong PyFlink bằng cột `METADATA`.
- Giải thích vì sao số source subtask có dữ liệu không vượt quá số partition.

> Bài này dùng `flink-sql-connector-kafka` 5.1.0-2.3 trên Flink 2.4.0, vì chưa có bản connector cho 2.4. Các bước dưới đây đã chạy đúng, nhưng tổ hợp này không được hỗ trợ chính thức. [Chi tiết phiên bản](../README.md#phiên-bản)

## Ba loại vị trí dễ bị nhầm

| Khái niệm | Nơi xem | Ví dụ |
| --- | --- | --- |
| Partition và offset của record | Value do bước `Format partition and offset` tạo | `p=0,offset=2,third` nghĩa là record `third` nằm ở offset 2 của partition 0 bên input |
| Offset đã commit của consumer group | `kafka-consumer-groups.sh --describe` | `CURRENT-OFFSET=3` nghĩa là vị trí **tiếp theo** cần đọc là 3 |
| Vị trí source lưu trong snapshot Flink | Checkpoint hoặc savepoint của job | Khi restore, Flink dùng vị trí này, không dùng offset của group |

```mermaid
flowchart TD
    K["Topic readings: 3 partition"] --> S["Kafka source chia partition thành split"]
    S --> T["Format partition and offset"]
    T --> O["Kafka sink ghi topic results"]
    S --> C["Checkpoint lưu vị trí từng split"]
    C --> R["Restore đọc vị trí từ snapshot"]
    C --> G["Checkpoint xong thì commit offset cho group"]
    G --> F["Job mới với --start committed đọc từ đây"]
```

## Đọc code: vì sao nguồn lại là Table API?

`KafkaSource` của PyFlink chỉ có deserializer cho **value**, không cho hàm Python đọc partition và offset. Table API có, qua cột `METADATA`. Vì vậy job khai báo nguồn bằng SQL rồi đổi sang DataStream:

```python
tables.execute_sql(f"""
    CREATE TABLE readings (
        `partition` INT METADATA VIRTUAL,
        `offset` BIGINT METADATA VIRTUAL,
        `value` STRING
    ) WITH (
        'connector' = 'kafka',
        'scan.startup.mode' = '{STARTUP_MODE[args.start]}',
        'format' = 'raw',
        ...
    )""")
records = tables.to_data_stream(tables.from_path("readings"))
```

Nếu chỉ cần value, dùng thẳng `KafkaSource` là gọn hơn. [Available Metadata](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/kafka/#available-metadata) · [Raw format](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/connectors/table/formats/raw/)

| Tham số `--start` | `scan.startup.mode` | Job mới bắt đầu ở đâu |
| --- | --- | --- |
| `earliest` | `earliest-offset` | Offset sớm nhất còn trong broker |
| `latest` | `latest-offset` | Cuối log lúc source khởi tạo |
| `committed` | `group-offsets` | Offset đã commit của `--group`. Group chưa có offset thì về `earliest` do `auto.offset.reset` |

Khi restore từ checkpoint hoặc savepoint, tham số này bị bỏ qua: vị trí lấy từ snapshot. Source commit offset về Kafka **khi checkpoint hoàn tất**, và việc commit đó chỉ để theo dõi tiến độ hoặc cho job mới, không dùng để phục hồi khi lỗi.

## Job này trên runtime

Cả job là một vertex:

```text
Source: KafkaSource-default_catalog.default_database.readings -> Calc[2] -> TableToDataStream -> Format partition and offset -> Write Kafka result: Writer -> Write Kafka result: Committer
```

Chỉ `Format partition and offset` là Python. Source, `Calc[2]` (do SQL sinh ra) và sink đều chạy trong JVM.

| Parallelism | Subtask | Slot | Partition mỗi source subtask đọc |
| ---: | ---: | ---: | --- |
| 2 | 2 | 2 | Một reader 2 partition, reader kia 1 |
| 4 | 4 | 4 | Tối đa 3 reader có dữ liệu, ít nhất 1 reader rảnh |

## Thực hành

### A. Lần theo partition và offset

```bash
cd flink-advanced-python/13-kafka-offsets
docker compose build jobmanager
docker compose up -d --no-build
docker compose ps -a
```

Đợi `topics` về **Exited (0)** và UI có hai slot. Khai báo hàm gọi Kafka CLI trong container, rồi submit:

```bash
kafka_cli() {
  local tool="$1"
  shift
  docker compose exec -T kafka "/opt/kafka/bin/kafka-${tool}.sh" --bootstrap-server kafka:19092 "$@"
}

kafka_cli topics --describe --topic readings
bash ../_shared/flink-job.sh run kafka_copy 2 --group offsets-lab --start earliest
```

Lưu JobID, đợi job **RUNNING**, rồi gửi ba record cùng Kafka key:

```bash
printf '%s\n' 'bike-01:first' 'bike-01:second' 'bike-01:third' | \
  kafka_cli console-producer --topic readings --property parse.key=true --property key.separator=:
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 8000
```

Kết quả trên topic sạch:

```text
p=0,offset=0,first
p=0,offset=1,second
p=0,offset=2,third
```

Ba record cùng key nên vào cùng partition, với offset tăng dần. Consumer tự dừng sau 8 giây không có record mới và in `TimeoutException`, đó là cách kết thúc bình thường.

### B. Job mới đọc tiếp từ committed offset

Trigger checkpoint để source commit offset, rồi xem group:

```bash
JOB_ID='thay-bang-job-id'
bash ../_shared/flink-job.sh checkpoint "$JOB_ID"
kafka_cli consumer-groups --describe --group offsets-lab
```

Đợi `CURRENT-OFFSET` của partition 0 bằng `LOG-END-OFFSET`, tức 3 và `LAG` 0. Cancel job, submit job **mới** rồi gửi thêm một record:

```bash
bash ../_shared/flink-job.sh cancel "$JOB_ID"
bash ../_shared/flink-job.sh run kafka_copy 2 --group offsets-lab --start committed
```

Đợi job mới **RUNNING**:

```bash
echo 'bike-01:fourth' | \
  kafka_cli console-producer --topic readings --property parse.key=true --property key.separator=:
kafka_cli console-consumer --topic results --from-beginning --timeout-ms 8000
```

Topic `results` chỉ có thêm `p=0,offset=3,fourth`. Ba dòng đầu hiện lại vì **console consumer** đọc từ đầu, không phải vì Flink ghi lại. Mỗi payload chỉ có một dòng là bằng chứng job mới không replay.

### C. Bốn reader, ba partition

Cancel job đang chạy, thêm một TaskManager để có 4 slot, rồi chạy p=4 với group mới:

```bash
JOB_ID='thay-bang-job-id-moi'
bash ../_shared/flink-job.sh cancel "$JOB_ID"
FLINK_SLOTS=2 docker compose up -d --no-build --no-deps --scale taskmanager=2 taskmanager
bash ../_shared/flink-inspect.sh cluster
```

Khi cluster báo 4 slot:

```bash
bash ../_shared/flink-job.sh run kafka_copy 4 --group offsets-scale-lab --start earliest
for i in $(seq 1 12); do echo "bike-$i:value-$i"; done | \
  kafka_cli console-producer --topic readings --property parse.key=true --property key.separator=:
```

Cả job là một vertex, nên metric của source nằm chung với các bước khác. Đọc số record qua bước Python của từng subtask bằng REST. Nếu kết quả rỗng, đợi vài giây rồi gọi lại:

```bash
JOB_ID='thay-bang-job-id-p4'
VERTEX_ID=$(curl -fsS "http://localhost:8081/jobs/$JOB_ID" | jq -r '.vertices[0].id')
for i in 0 1 2 3; do
  curl -fsS "http://localhost:8081/jobs/$JOB_ID/vertices/$VERTEX_ID/subtasks/$i/metrics?get=Format_partition_and_offset.numRecordsOut" \
    | jq -r --arg i "$i" '"subtask \($i): \(.[0].value // "chưa có")"'
done
```

Kết quả tham chiếu:

```text
subtask 0: 0
subtask 1: 7
subtask 2: 6
subtask 3: 3
```

Tổng là 16, gồm 4 record cũ được đọc lại (group mới, `earliest`) và 12 record mới. Subtask 0 không có partition nào. Subtask nào rảnh và số record mỗi partition có thể khác trên máy bạn. Thêm reader không giúp ích khi số partition không đổi.

## Khi kết quả khác dự đoán

- **`CURRENT-OFFSET` chưa tăng dù record đã ở `results`.** Source chỉ commit khi checkpoint hoàn tất. Đợi checkpoint kế tiếp (mỗi 5 giây) rồi xem lại.
- **Log có `Failed to commit consumer offsets for checkpoint`.** Trong các lần chạy thử, cảnh báo này xuất hiện một hai lần lúc job mới khởi động rồi tự hết. Lần commit sau ghi đè.
- **Record nằm rải nhiều partition.** Bạn đã gửi với nhiều key hoặc không có key. Xem partition thật bằng `kafka_cli console-consumer --topic readings --from-beginning --timeout-ms 4000 --property print.partition=true --property print.key=true`.

**Tự kiểm tra.** Cancel rồi submit lại với `--group offsets-lab --start earliest`. Job đọc lại từ đầu dù group đã có offset, vì `earliest` không nhìn tới committed offset. Topic `results` sẽ có thêm bản sao của mọi record.

## Kết thúc lab

```bash
docker compose down
```

Topic và offset nằm trong volume `kafka-data` và được giữ lại. Muốn làm lại từ topic sạch, chạy `docker compose down -v`. Lệnh này xóa cả checkpoint của bài.
