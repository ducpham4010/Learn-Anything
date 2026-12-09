# 15 · union nhiều DataStream

Đọc [UnionJob.java](../_shared/src/main/java/learn/flink/advanced/UnionJob.java). Hai input streams chuẩn hóa thành cùng kiểu `Tuple3<region, device, speed>` rồi đi vào một sink. `union` chuyển từng record từ các input vào cùng DataStream, với nguồn được giữ trong cột `region`. [DataStream Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi TaskManager đăng ký. Submit, đợi job `FINISHED` rồi kiểm tra log.

```bash
bash ../_shared/flink-job.sh run UnionJob 1
docker compose logs taskmanager | grep 'merged>'
```

Kết quả gồm **bốn dòng**, trong đó có cả `(north,bike-01,10)` và `(south,bike-01,10)`. Thứ tự giữa các nguồn phụ thuộc vào lịch sử phát record của từng input. Mở graph và xem hai nhánh hội tụ về một sink.

**Tự thử.** Thêm nguồn thứ ba cũng phát `bike-01,10`, normalize và đổi thành `north.union(south, third)`. Kết quả có năm dòng. Nếu mục đích là deduplicate giữa các nguồn, xác định khóa nhận diện record rồi áp dụng keyed state như [bài 04](../04-keyed-state/README.md).

```bash
docker compose down
```
