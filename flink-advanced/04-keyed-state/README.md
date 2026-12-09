# 04 · keyBy, ValueState và timer

Đọc [KeyedStateJob.java](../_shared/src/main/java/learn/flink/advanced/KeyedStateJob.java). Hai source subtasks phát tổng cộng 24 số. `keyBy` chuyển chúng tới hai keyed subtasks. Mỗi key có một `ValueState<Long>`. Lần đầu thấy key, operator đăng ký processing-time timer 150 ms để đọc state của key đó từ `onTimer()`. [Working with State](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/) · [ProcessFunction](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/process_function/)

```bash
docker compose build jobmanager
docker compose up -d --no-build
```

Đợi UI có hai slots. Chạy từng job một và lưu log của mỗi lần ở hai mốc riêng để so sánh. Đợi job `FINISHED` và đọc log tương ứng.

```bash
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)
bash ../_shared/flink-job.sh run KeyedStateJob 2 --skew false
docker compose logs --since "$FROM" taskmanager | grep -E 'state(:[0-9]+)?>.*(key=|timer)'
```

Gán lại `FROM` rồi lặp lại với `--skew true`. Đếm 24 dòng có `input=` theo `subtask=`, và tìm key nóng:

```bash
docker compose logs --since "$FROM" taskmanager | grep 'key=bike-0 input='
docker compose logs --since "$FROM" taskmanager | sed -n 's/.* input=.* subtask=\([0-9][0-9]*\).*/\1/p' | sort | uniq -c
```

Ở cả hai lần, một key chỉ xuất hiện trên một subtask. Với skew, `bike-0` nhận **19/24** records. Hai key khác nhau vẫn có thể nằm cùng subtask. Dòng `timer key=...` cho thấy timer đọc state theo key. Những timer còn lịch sau khi nguồn bounded kết thúc có thể chưa chạy.

**Tự làm.** Dự đoán điều gì xảy ra nếu tăng parallelism mà `bike-0` vẫn nhận gần hết traffic. Một key vẫn vào một subtask. Khi phép tính hỗ trợ tách và hợp nhất aggregate, sharding khóa nóng có thể chia tải.

```bash
docker compose down
```
