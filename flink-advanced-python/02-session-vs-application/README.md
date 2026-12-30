# 02 · Session mode và Application mode

Cùng một file Python có thể chạy trên Flink theo hai cách. **Session mode** dựng sẵn một cluster dùng chung, rồi nộp job vào bằng `flink run -py`. **Application mode** dựng một cluster riêng cho đúng một ứng dụng, và chính JobManager chạy `main()`. Bài này chạy cùng [`deployment_mode.py`](../_shared/jobs/deployment_mode.py) ở cả hai mode, rồi trả lời bằng log và trạng thái container bốn câu hỏi: **process Python chạy `main()` do ai khởi động, cluster sống bao lâu, các job có tranh tài nguyên với nhau không, và lỗi của một bên lan tới đâu.** [Kiến trúc và thuật ngữ](../ARCHITECTURE.md) · [Bài 01 · Giải phẫu cluster](../01-cluster-anatomy/README.md)

**Sau bài này, bạn làm được:**

- Giải thích Session mode và Application mode khác nhau ở vòng đời cluster, nơi chạy `main()`, cách nộp job và mức cô lập.
- Khởi động mỗi mode bằng Docker cho một job Python và nhận ra mode đang chạy qua log, REST và trạng thái container.
- Dự đoán ảnh hưởng của lỗi trong `main()`, lỗi thiếu slot và lỗi TaskManager ở từng mode.

## 1. Hai câu hỏi định nghĩa một deployment mode

1. **Vòng đời và mức cô lập của cluster.** Cluster có sẵn và dùng chung cho nhiều job, hay được tạo riêng cho một ứng dụng rồi tắt theo ứng dụng?
2. **Nơi chạy `main()`.** `main()` không xử lý record. Nó chỉ dựng dataflow và gọi `env.execute()` để nộp đồ thị. Việc này chạy ở client hay cạnh JobManager?

Với job Python, `main()` luôn chạy trong một **process Python**, do class Java `org.apache.flink.client.python.PythonDriver` khởi động. Deployment mode quyết định JVM nào chạy `PythonDriver`: JVM của client hay JVM của JobManager.

Còn **resource provider** (standalone, Kubernetes, YARN) trả lời một câu hỏi khác: ai khởi động tiến trình JobManager và TaskManager. Lab này dùng standalone trên Docker, nên bạn tự khởi động mọi container bằng Compose. [Deployment Modes](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/overview/#deployment-modes)

## 2. Hai mode cạnh nhau

```mermaid
flowchart LR
    subgraph S["Session mode"]
        subgraph C["Client"]
            CJ["JVM CliFrontend"] -->|"khởi động"| CP["Python: main()"]
        end
        subgraph SC["Session cluster chạy sẵn"]
            SJ["JobManager"]
            ST["TaskManager: slot của A, slot của B"]
        end
        C -->|"Nộp StreamGraph qua REST"| SJ
        SJ --> ST
    end
```

```mermaid
flowchart LR
    subgraph A["Application mode: một cluster cho ứng dụng orders"]
        subgraph JM["Container JobManager"]
            AJ["JVM StandaloneApplicationClusterEntryPoint"] -->|"khởi động"| AP["Python: main()"]
            AP -->|"execute() nộp đồ thị tại chỗ"| AJ
        end
        AT["TaskManager riêng của orders"]
        AJ --> AT
        AJ -->|"Ứng dụng kết thúc"| X["JobManager tắt"]
    end
```

| Tiêu chí | Session mode | Application mode |
| --- | --- | --- |
| Cluster được tạo khi nào | Trước khi có job | Khi deploy ứng dụng |
| Cluster tắt khi nào | Khi người vận hành tắt | Khi ứng dụng kết thúc |
| JVM khởi động `main()` Python | `flink run`: client, `org.apache.flink.client.cli.CliFrontend`. REST `run-application`: JobManager, `org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint` | JobManager: `org.apache.flink.container.entrypoint.StandaloneApplicationClusterEntryPoint` |
| Nộp job | `flink run -py`, hoặc REST `/jars/<jar-id>/run-application` | Lệnh khởi động cluster chứa đường dẫn file `.py`. REST trả `Not found: /jobs` |
| Tranh slot | Có, giữa mọi job trong cluster | Chỉ giữa các job của cùng ứng dụng |
| Lỗi trong `main()` | Client báo lỗi. Cluster vẫn chạy | JobManager thoát. Không có job nào chạy |
| TaskManager chết | Mọi job có subtask trên TaskManager đó đều bị ảnh hưởng | Chỉ ứng dụng đó bị ảnh hưởng |
| Dùng khi | Phát triển, thử nghiệm, nhiều job ngắn | Job production chạy dài, cần cô lập |

### Cùng hai mode trên các resource provider

| Resource provider | Session mode | Application mode |
| --- | --- | --- |
| Standalone Docker (lab này) | `jobmanager` + `taskmanager`, rồi `flink run -py app.py` | `standalone-job --job-classname org.apache.flink.client.python.PythonDriver -py app.py` + `taskmanager` |
| Native Kubernetes | `bin/kubernetes-session.sh`, rồi `flink run --target kubernetes-session -py app.py` | `bin/flink run --target kubernetes-application -py app.py` cùng tên image chứa Python và job |
| YARN | `bin/yarn-session.sh`, rồi `flink run -t yarn-session -py app.py` | `bin/flink run -t yarn-application -py app.py` |

Lab chỉ chạy hai lệnh ở hàng đầu. Hai hàng sau là hướng tra cứu, cần thêm tham số tùy môi trường. [Submitting PyFlink Jobs](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/deployment/cli/#submitting-pyflink-jobs)

## 3. Code và cấu hình của lab

| Đoạn code | Chạy ở đâu | In gì |
| --- | --- | --- |
| `parent_jvm()` trong `main()` | Process Python của `main()` | Main class của JVM cha, đọc từ `/proc/<ppid>/cmdline` |
| `raise ValueError("--rate must be greater than 0")` | Như trên | Lỗi trong `main()` để so sánh hai mode |
| `NumberSequenceSource` → `Pace` → `Tag with TaskManager` → `print("mode")` | TaskManager và Python worker | `mode> app=A tick=7 taskmanager=<hostname>/<IP>` |

Tham số: `--name` (mặc định `A`), `--records` (mặc định 1 tỉ), `--rate` (mặc định 1 record/giây).

| File | Compose project | Lệnh JobManager | Job được nộp thế nào |
| --- | --- | --- | --- |
| [`compose.yaml`](compose.yaml) | `flink-advanced-python-02-session` | `jobmanager` | `bash ../_shared/flink-job.sh run deployment_mode 1 --name A` |
| [`compose.application.yaml`](compose.application.yaml) | `flink-advanced-python-02-application` | `standalone-job --job-classname org.apache.flink.client.python.PythonDriver -py /jobs/deployment_mode.py --name ${APP_NAME:-orders} --records ${APP_RECORDS:-30} --rate ${APP_RATE:-2}` | JobManager tự chạy `main()` khi khởi động |

Hai project dùng chung cổng UI 8081. Chạy lần lượt Phần A rồi Phần B và `down` cluster cũ trước khi bật cluster mới.

## 4. Phần A · Session cluster

Mọi lệnh chạy từ thư mục `flink-advanced-python/02-session-vs-application`.

### A1. Khởi động cluster trước khi có job

```bash
cd flink-advanced-python/02-session-vs-application
docker compose build jobmanager
docker compose up -d --no-build
bash ../_shared/flink-inspect.sh cluster
```

Đợi kết quả `1 TaskManager, 2 slot tổng, 2 slot trống, 0 job RUNNING`.

### A2. Nộp hai job vào cùng cluster

```bash
bash ../_shared/flink-job.sh run deployment_mode 1 --name A
bash ../_shared/flink-job.sh run deployment_mode 1 --name B
```

Mỗi lệnh in một dòng `[main]` ngay trong terminal:

```text
[main] app=A main() is running in Python pid 1049, started by JVM org.apache.flink.client.cli.CliFrontend on host 4c8b28bfe6df/172.20.0.2
Job has been submitted with JobID 35076d2567041d4c2e65371cd4f66f3c
```

`CliFrontend` là main class của lệnh `flink run`. Trong lab, client chạy nhờ trong container `jobmanager`, nên hostname trùng với JobManager. JVM và process Python của client tắt ngay sau khi in JobID. Ngoài thực tế, client thường chạy trên máy dev hoặc trong CI, và máy đó cũng phải cài PyFlink.

### A3. Xác nhận hai job dùng chung TaskManager

```bash
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-inspect.sh python
docker compose logs --tail 4 taskmanager
```

Kết quả tham chiếu:

```text
Cluster: 1 TaskManager, 2 slot tổng, 0 slot trống, 2 job RUNNING
  TaskManager 172.20.0.3:42353-06805a: 2 slot, 0 trống
    slot đã cấp cho job 82378d1e5d284af4f488349d777dce8a, managed memory 256 MB
    slot đã cấp cho job 35076d2567041d4c2e65371cd4f66f3c, managed memory 256 MB
taskmanager-1  | mode> app=A tick=4 taskmanager=f0a07a1aeaf4/172.20.0.3
taskmanager-1  | mode> app=B tick=2 taskmanager=f0a07a1aeaf4/172.20.0.3
```

Hai job dùng chung một JVM TaskManager, mỗi job một slot. Mỗi job vẫn có Python worker riêng, nên lệnh `python` liệt kê hai process.

### A4. Job thứ ba tranh slot

```bash
bash ../_shared/flink-job.sh run deployment_mode 1 --name C
```

CLI vẫn trả JobID vì Dispatcher đã nhận job. Cluster không còn slot trống, nên job C chuyển **FAILED** gần như ngay, khoảng 0,2 giây trong lần đo. Mở job C trong UI, tab **Exceptions**, tìm:

```text
NoResourceAvailableException: Could not acquire the minimum required resources.
```

Lỗi hiện nhanh như vậy khi cluster đã chạy quá khoảng startup 12 giây. [Bài 03](../03-slots-parallelism/README.md) giải thích. A và B vẫn RUNNING.

### A5. Lỗi trong `main()` chỉ dừng client

```bash
bash ../_shared/flink-job.sh run deployment_mode 1 --name D --rate 0
```

Terminal in dòng `[main]`, rồi traceback Python, rồi stack trace Java:

```text
ValueError: --rate must be greater than 0
org.apache.flink.client.program.ProgramAbortException: java.lang.RuntimeException: Python process exits with code: 1
```

Nguyên nhân luôn nằm ở traceback Python phía trên. Phần Java chỉ nói rằng process Python đã thoát với lỗi. UI không có job D vì `main()` dừng trước `env.execute()`. A và B vẫn chạy.

### A6. TaskManager chết kéo theo mọi job trên nó

```bash
docker compose kill taskmanager
```

Theo dõi UI. Trong hai lần chạy thử, sau 35 và 43 giây cả A và B cùng **FAILED**. Lab đặt `restart-strategy.type: none` nên job không tự thử lại. Tab **Exceptions** của mỗi job ghi cùng một nguyên nhân, là mất heartbeat hoặc mất kết nối tới TaskManager:

```text
Heartbeat of TaskManager with id 172.20.0.3:42353-06805a timed out.
```

Đây là rủi ro dùng chung tài nguyên của Session mode: một sự cố ở TaskManager ảnh hưởng mọi job có subtask trên đó.

### A7. Cluster vẫn sống sau khi mọi job lỗi

```bash
docker compose up -d --no-build taskmanager
bash ../_shared/flink-inspect.sh cluster
```

TaskManager mới đăng ký 2 slot trống. JobManager không khởi động lại: UI vẫn giữ lịch sử của A, B, C và sẵn sàng nhận job mới.

### A8. `main()` do JobManager khởi động, vẫn là session cluster

REST `run-application` cho phép session cluster tự chạy `main()`. API này nhận một JAR, nên với Python ta upload JAR chứa `PythonDriver` có sẵn trong image, rồi truyền đường dẫn file `.py` làm tham số:

```bash
JAR_ID=$(docker compose exec -T jobmanager curl -s \
  -F jarfile=@/opt/flink/opt/flink-python-2.4.0.jar localhost:8081/jars/upload \
  | jq -r '.filename | split("/") | last')
curl -s -X POST -H 'Content-Type: application/json' \
  "localhost:8081/jars/$JAR_ID/run-application" \
  -d '{"entryClass":"org.apache.flink.client.python.PythonDriver","programArgsList":["-py","/jobs/deployment_mode.py","--name","E"]}'
```

REST trả `applicationid` ngay, vì application chạy bất đồng bộ. Đợi khoảng 10 giây rồi xem `main()` đã chạy ở đâu:

```bash
docker compose logs jobmanager | grep '| \[main\]'
curl -s localhost:8081/applications/overview | jq -c '.applications[] | [.name, .status, .jobs]'
```

Kết quả tham chiếu, chỉ giữ phần của E:

```text
jobmanager-1  | [main] app=E main() is running in Python pid 2117, started by JVM org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint on host 4c8b28bfe6df/172.20.0.2
["org.apache.flink.client.python.PythonDriver","RUNNING",{"RUNNING":1}]
```

Dòng `[main]` giờ nằm trong log của JobManager, và JVM cha là entry point của **session** cluster. Các job nộp bằng `flink run` có tên `SingleJobApplication(<tên job>)` trong cùng danh sách.

Gửi lại lệnh `run-application` với `"--name","F","--rate","0"`. `main()` ném lỗi, application F chuyển `FAILED` và không có job nào, nhưng JobManager vẫn chạy và E không bị ảnh hưởng. So với bước B5: cùng một lỗi, nhưng cluster của Application mode sẽ tắt.

Dừng Phần A trước khi sang Phần B:

```bash
docker compose down
```

## 5. Phần B · Application cluster

Khai báo hàm `app` để mọi lệnh Compose trỏ tới `compose.application.yaml`. Hàm còn tăng `slot.request.timeout` lên 60 giây, vì ở Application mode, JobManager nộp job ngay khi khởi động, có thể trước khi TaskManager kịp đăng ký slot.

```bash
app() { FLINK_SLOT_TIMEOUT='60 s' docker compose -f compose.application.yaml "$@"; }
```

### B1. Khởi động là chạy job, không có `flink run`

Lần đầu, cho ứng dụng chạy 600 record ở 2 record/giây, khoảng 5 phút, để có thời gian quan sát:

```bash
APP_RECORDS=600 app up -d --no-build
```

Đợi khoảng 20 giây rồi xem:

```bash
app logs jobmanager | grep -E '\| \[main\]|EmbeddedExecutor'
bash ../_shared/flink-inspect.sh cluster
```

Kết quả tham chiếu:

```text
jobmanager-1  | [main] app=orders main() is running in Python pid 750, started by JVM org.apache.flink.container.entrypoint.StandaloneApplicationClusterEntryPoint on host 5d0f54eec8b8/172.20.0.2
jobmanager-1  | ... EmbeddedExecutor [] - Submitting Job with JobId=3176ae69654a792c71211b44b1616a6b.
Cluster: 1 TaskManager, 2 slot tổng, 1 slot trống, 1 job RUNNING
```

Dòng `[main]` nằm trong **log của JobManager**, và JVM cha là `StandaloneApplicationClusterEntryPoint`. `EmbeddedExecutor` cho thấy `execute()` nộp đồ thị cho Dispatcher ngay trong JVM đó, không qua REST.

### B2. Cluster không nhận job từ bên ngoài

```bash
app exec -T jobmanager flink run -d -p 1 -py /jobs/deployment_mode.py --name extra
curl -s -X POST -H 'Content-Type: application/json' localhost:8081/jobs -d '{}'
```

Lệnh `flink run` vẫn chạy `main()` trong client, nhưng bước nộp thất bại với `JobSubmissionException: Failed to submit ExecutionPlan.` Client thử lại nhiều lần nên lỗi hiện ra sau khoảng một phút. Gọi REST trực tiếp cho thấy lý do:

```text
{"errors":["Not found: /jobs"]}
```

REST của Application cluster không có endpoint nộp job. Slot trống thứ hai chỉ phục vụ job của chính ứng dụng `orders`.

### B3. Cancel ứng dụng thì JobManager tắt

```bash
app exec -T jobmanager flink list
JOB_ID='thay-bang-job-id'
app exec -T jobmanager flink cancel "$JOB_ID"
app ps -a
app logs jobmanager | grep -E 'application status|exit code'
```

Kết quả tham chiếu:

```text
jobmanager    Exited (0)
taskmanager   Up
... Shutting StandaloneApplicationClusterEntryPoint down with application status CANCELED. Diagnostics null.
... Terminating cluster entrypoint process StandaloneApplicationClusterEntryPoint with exit code 0.
```

UI ở cổng 8081 không còn truy cập được. **TaskManager vẫn chạy** vì ở standalone, Flink không quản lý tiến trình TaskManager. Trên Kubernetes hoặc YARN native, ResourceManager tự trả TaskManager. Luôn dọn cả cluster trước khi chạy lại, để TaskManager cũ không bám vào JobManager đã mất:

```bash
app down
```

### B4. Ứng dụng tự kết thúc thì cluster cũng kết thúc

Lần này dùng mặc định của file Compose: 30 record ở 2 record/giây.

```bash
app up -d --no-build
```

Đợi khoảng 40 giây để job chạy xong, rồi xem:

```bash
app ps -a
app logs jobmanager | grep -E 'Application completed|application status|exit code'
app down
```

Kết quả tham chiếu:

```text
jobmanager    Exited (0)
... PackagedProgramApplication [] - Application completed SUCCESSFULLY
... Shutting StandaloneApplicationClusterEntryPoint down with application status SUCCEEDED. Diagnostics null.
... Terminating cluster entrypoint process StandaloneApplicationClusterEntryPoint with exit code 0.
```

### B5. Lỗi trong `main()` làm cluster dừng

```bash
APP_RATE=0 app up -d --no-build
```

Đợi khoảng 15 giây rồi xem:

```bash
app ps -a
app logs jobmanager | grep -E '\| \[main\]|\| ValueError|exit code'
app down
```

JobManager in dòng `[main]`, rồi `ValueError: --rate must be greater than 0`, rồi tiến trình thoát với mã 1443. Docker hiển thị `Exited (163)`. So với A5: cùng một lỗi, nhưng ở Application mode, lỗi làm cả cluster không phục vụ được.

## 6. Đối chiếu kết quả

| Câu hỏi | Session mode (Phần A) | Application mode (Phần B) |
| --- | --- | --- |
| JVM nào khởi động `main()` Python | `CliFrontend`, in ra terminal. Với `run-application` là `StandaloneSessionClusterEntrypoint`, in vào log JobManager | `StandaloneApplicationClusterEntryPoint`, in vào log JobManager |
| Nộp thêm job được không | Được, nếu còn slot | Không. REST trả `Not found: /jobs` |
| Job kết thúc thì sao | Cluster vẫn chạy, UI giữ lịch sử | JobManager thoát `Exited (0)`, TaskManager standalone vẫn chạy |
| Lỗi trong `main()` | Client báo lỗi hoặc application FAILED, cluster bình thường | JobManager thoát với mã khác 0 |
| TaskManager chết | A và B cùng FAILED | Chỉ ứng dụng của cluster đó bị ảnh hưởng |

**Khi kết quả khác dự đoán:**

- **Phần B báo cổng 8081 đã bị dùng.** Cluster của Phần A còn chạy. Chạy `docker compose down` trong thư mục bài.
- **Ứng dụng FAILED ngay khi khởi động với `NoResourceAvailableException`.** Còn TaskManager của lần chạy trước. Chạy `app down` rồi `app up -d --no-build`.
- **Không thấy dòng `[main]` trong log JobManager.** Process Python cần vài giây để khởi động. Đợi rồi đọc lại log.

## 7. Tự kiểm tra

1. **Một `print()` đặt trong `tag_with_task_manager` in ra ở đâu trong mỗi mode?** Ở cả hai mode, nó in vào log của TaskManager, vì hàm đó luôn chạy trong Python worker. Chỉ code trong `main()` đổi chỗ chạy.
2. **Trong Application mode, `main()` cần đọc file cấu hình nằm trên laptop của bạn. Có được không?** Không, vì `main()` chạy trong container JobManager. File phải nằm trong image, trên volume hoặc ở storage mà JobManager truy cập được.
3. **Team có 20 job nhỏ, mỗi job chạy vài phút mỗi giờ. Mode nào tiết kiệm hơn, và đổi lại rủi ro gì?** Session mode tiết kiệm vì không dựng cluster cho mỗi lần chạy. Đổi lại, các job tranh slot và chịu chung sự cố TaskManager hoặc JobManager.

## Kết thúc lab

```bash
docker compose down
app down
```

Nếu đã mở terminal mới, khai báo lại hàm `app` ở Phần B trước khi chạy dòng thứ hai. Bài này không tạo checkpoint nên không có dữ liệu cần giữ.
