# 01 · DataStream và map

Đọc [MapJob.java](../_shared/src/main/java/learn/flink/advanced/MapJob.java). Ba dòng CSV đi qua `map` để thành `DataStream<Tuple2<String, Integer>>`. Mỗi đầu vào tạo đúng một tuple. `returns(Types.TUPLE(...))` khai báo type information tường minh cho lambda trả về kiểu generic. Khi gọi `env.execute()`, Flink nộp job graph tới scheduler. [DataStream Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi [Flink UI](http://localhost:8081) có slot rồi submit. Chờ job `FINISHED` trước khi đọc log.

```bash
bash ../_shared/flink-job.sh run MapJob 1 --factor 2
docker compose logs taskmanager | grep 'mapped>'
```

Kết quả gồm `(bike-01,20)`, `(bike-02,40)` và `(bike-03,0)`. Chạy lại với `--factor 3` để kiểm tra có đúng ba record nữa và schema y như cũ.

**Thử sửa code.** Tạm bỏ `.returns(...)`, build lại và thực hiện `docker compose up -d --no-build --force-recreate` trước khi submit lại. Quan sát Flink có suy ra được kiểu generic từ lambda trong môi trường đó hay báo lỗi type extraction. Sau đó viết một `MapFunction<String, Tuple2<String, Integer>>` có kiểu đầu ra cụ thể và so kết quả.

```bash
docker compose down
```
