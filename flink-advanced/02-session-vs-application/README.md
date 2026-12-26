# 02 · Session mode và Application mode

Cùng một file JAR có thể chạy trên Flink theo hai cách. **Session mode** dựng sẵn một cluster dùng chung, rồi nộp job vào bằng `flink run`. **Application mode** dựng một cluster riêng cho đúng một ứng dụng, và chính JobManager chạy `main()`. Bài này chạy cùng [`DeploymentModeJob`](../_shared/src/main/java/learn/flink/advanced/DeploymentModeJob.java) ở cả hai mode, rồi trả lời bằng log và trạng thái container bốn câu hỏi: **`main()` chạy trong JVM nào, cluster sống bao lâu, các job có tranh tài nguyên với nhau không, và lỗi của một bên lan tới đâu.** [Kiến trúc và thuật ngữ](../ARCHITECTURE.md) · [Bài 01 · Giải phẫu cluster](../01-cluster-anatomy/README.md)

**Sau bài này, bạn làm được:**

- Giải thích Session mode và Application mode khác nhau ở vòng đời cluster, nơi chạy `main()`, cách nộp job và mức cô lập.
- Khởi động mỗi mode bằng Docker và nhận ra mode đang chạy qua log, REST và trạng thái container.
- Dự đoán ảnh hưởng của lỗi trong `main()`, lỗi thiếu slot và lỗi TaskManager ở từng mode.
- Chọn mode phù hợp cho môi trường phát triển và production.

## 1. Hai câu hỏi định nghĩa một deployment mode

Theo tài liệu Flink, deployment mode khác nhau ở hai điểm:

1. **Vòng đời và mức cô lập của cluster.** Cluster có sẵn và dùng chung cho nhiều job, hay được tạo riêng cho một ứng dụng rồi tắt theo ứng dụng?
2. **Nơi chạy `main()`.** `main()` không xử lý record. Nó chỉ dựng dataflow và gọi `env.execute()` để nộp StreamGraph. Việc này chạy ở client hay trong JobManager?

Còn **resource provider** (standalone, Kubernetes, YARN) trả lời một câu hỏi khác: ai khởi động tiến trình JobManager và TaskManager. Lab này dùng standalone trên Docker, nên bạn tự khởi động mọi container bằng Compose.

Flink 2.3 còn đặt một tầng **application** phía trên job: một application là một lần chạy `main()`, có Application ID và chứa các job mà `main()` nộp. Bạn thấy tầng này ở tab **Applications** của UI và `GET /applications/overview`, ở cả hai mode. [Deployment Modes](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/overview/#deployment-modes)

## 2. Session mode

```mermaid
flowchart LR
    subgraph C["Các client"]
        CA["flink run job A: chạy main() của A"]
        CB["flink run job B: chạy main() của B"]
    end
    subgraph SC["Session cluster chạy sẵn, sống lâu"]
        subgraph JMS["JobManager"]
            DS["Dispatcher và REST"]
            JA["JobMaster A"]
            JB["JobMaster B"]
        end
        subgraph TMS["TaskManager dùng chung"]
            SA["Slot 1: task của A"]
            SB["Slot 2: task của B"]
        end
    end
    CA -->|"POST StreamGraph và JAR"| DS
    CB -->|"POST StreamGraph và JAR"| DS
    DS --> JA
    DS --> JB
    JA --> SA
    JB --> SB
```

- Cluster được khởi động trước, độc lập với job. Job kết thúc thì cluster vẫn chạy và chờ job tiếp theo.
- Mỗi lần `flink run`, client chạy `main()`, dựng StreamGraph rồi gửi StreamGraph cùng JAR qua REST. JobManager gộp chain để ra JobGraph. Lỗi trong `main()` chỉ dừng client.
- Từ Flink 2.3, REST `POST /jars/<jar-id>/run-application` cho phép session cluster tự chạy `main()` trong JobManager. Cluster vẫn dùng chung, chỉ nơi chạy `main()` đổi. Bước A8 thử cách này.
- Các job dùng chung JobManager và TaskManager. Chúng tranh nhau slot. Một TaskManager chết thì mọi job có subtask trên đó cùng lỗi.
- Ưu điểm: nộp job nhanh vì không phải dựng cluster, tiết kiệm tài nguyên khi có nhiều job nhỏ, thuận tiện cho phát triển và SQL Client.

## 3. Application mode

```mermaid
flowchart LR
    subgraph AC["Application cluster cho ứng dụng orders"]
        subgraph JMA["JobManager"]
            EP["Entry point chạy main() của orders"]
            DA["Dispatcher"]
            JO["JobMaster orders"]
        end
        subgraph TMA["TaskManager riêng của orders"]
            S1["Slot 1: task của orders"]
            S2["Slot 2: trống"]
        end
    end
    IMG["Image chứa JAR trong /opt/flink/usrlib"] --> EP
    EP -->|"execute() nộp StreamGraph trong cùng JVM"| DA
    DA --> JO
    JO --> S1
    JO -->|"Ứng dụng kết thúc"| X["JobManager tắt"]
```

- Cluster được tạo cho **một ứng dụng**. Lệnh khởi động JobManager đã chứa tên class và tham số. Không có bước `flink run`.
- `main()` chạy **bên trong JobManager**. JAR và thư viện phải có sẵn trong image, ở `/opt/flink/usrlib`, nên client không phải tải dependency hay upload JAR.
- Khi job của ứng dụng kết thúc (FINISHED, CANCELED hoặc FAILED), JobManager tắt. REST của cluster không nhận job mới từ bên ngoài.
- Ưu điểm: cô lập tài nguyên giữa các ứng dụng, giảm tải cho máy client, vòng đời rõ ràng. Đây là mode khuyến nghị cho job production. Một ứng dụng có thể gọi `execute()` nhiều lần, nhưng High Availability chỉ hỗ trợ ứng dụng có một job streaming hoặc nhiều job batch.

## 4. So sánh

| Tiêu chí | Session mode | Application mode |
| --- | --- | --- |
| Cluster được tạo khi nào | Trước khi có job | Khi deploy ứng dụng |
| Cluster tắt khi nào | Khi người vận hành tắt | Khi ứng dụng kết thúc |
| `main()` chạy trong JVM | `flink run`: client, `org.apache.flink.client.cli.CliFrontend`. REST `run-application`: JobManager, `org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint` | JobManager: `org.apache.flink.container.entrypoint.StandaloneApplicationClusterEntryPoint` |
| Đồ thị tạo ở đâu | StreamGraph ở nơi chạy `main()`, JobGraph ở JobManager | Cả hai ở JobManager |
| Nộp job | `flink run`, hoặc REST `/jars/upload` rồi `/jars/<jar-id>/run-application` | Lệnh khởi động cluster chứa class. REST trả `404 Not found: /jobs` |
| Số job | Nhiều job từ nhiều người | Job của một ứng dụng |
| Tranh slot | Có, giữa mọi job trong cluster | Chỉ giữa các job của cùng ứng dụng |
| Lỗi trong `main()` | Client báo lỗi, hoặc application FAILED nếu dùng `run-application`. Cluster vẫn chạy | JobManager thoát. Không có job nào chạy |
| TaskManager chết | Mọi job có subtask trên TaskManager đó đều bị ảnh hưởng | Chỉ ứng dụng đó bị ảnh hưởng |
| Thời gian khởi động job | Nhanh, cluster đã sẵn | Chậm hơn, phải dựng cluster |
| Dùng khi | Phát triển, thử nghiệm, nhiều job ngắn, SQL Client | Job production chạy dài, cần cô lập |

**Per-Job mode.** Tài liệu Flink 1.x còn nhắc tới chế độ thứ ba, chỉ có trên YARN: mỗi job một cluster nhưng `main()` vẫn chạy ở client. Flink 2.0 đã bỏ chế độ này. Dùng Application mode thay thế.

### Cùng hai mode trên các resource provider

| Resource provider | Session mode | Application mode |
| --- | --- | --- |
| Standalone Docker (lab này) | `jobmanager` + `taskmanager`, rồi `flink run` | `standalone-job --job-classname <class> [tham số]` + `taskmanager` |
| Standalone trên máy | `bin/start-cluster.sh`, rồi `bin/flink run` | `bin/standalone-job.sh start --job-classname <class>` + `bin/taskmanager.sh start` |
| Native Kubernetes | `bin/kubernetes-session.sh`, rồi `flink run --target kubernetes-session` | `bin/flink run --target kubernetes-application local:///opt/flink/usrlib/app.jar` |
| YARN | `bin/yarn-session.sh`, rồi `flink run -t yarn-session` | `bin/flink run -t yarn-application app.jar` |
| Flink Kubernetes Operator | `FlinkDeployment` không có `job`, kèm các `FlinkSessionJob` | `FlinkDeployment` có `job` |

Flink 2.0 đã bỏ lệnh `flink run-application` của bản 1.x. Dùng `flink run` với target `kubernetes-application` hoặc `yarn-application` như trong bảng.

Ở standalone, ResourceManager không tự khởi động hay tắt TaskManager. Trên Kubernetes và YARN native, ResourceManager xin thêm TaskManager khi cần và trả lại khi ứng dụng kết thúc. [Docker setup](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/) · [Native Kubernetes](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/native_kubernetes/)

## 5. Code và cấu hình của lab

`DeploymentModeJob` in một dòng từ `main()` rồi chạy một pipeline nhỏ:

| Đoạn code | Chạy ở đâu | In gì |
| --- | --- | --- |
| `System.getProperty("sun.java.command")` trong `main()` | Client hoặc JobManager, tùy mode | `[main] app=A main() is running in JVM <main class của JVM> on host <hostname>/<IP>` |
| `if (rate <= 0) throw new IllegalArgumentException(...)` | Như trên | Lỗi trong `main()` để so sánh hai mode |
| `DataGeneratorSource` → `TagWithTaskManager.map` → `print("mode")` | TaskManager | `mode> app=A tick=7 taskmanager=<hostname>/<IP>` |

Tham số: `--name` (mặc định `A`), `--records` (mặc định không giới hạn), `--rate` (mặc định 1 record/giây).

Hai file Compose trong thư mục bài dùng cùng image `learn-anything/flink-advanced:2.3.1` và cùng [`services.yaml`](../_shared/services.yaml). Chỉ lệnh khởi động JobManager khác nhau:

| File | Compose project | Lệnh JobManager | Job được nộp thế nào |
| --- | --- | --- | --- |
| [`compose.yaml`](compose.yaml) | `flink-advanced-02-session` | `jobmanager` | `bash ../_shared/flink-job.sh run DeploymentModeJob 1 --name A` |
| [`compose.application.yaml`](compose.application.yaml) | `flink-advanced-02-application` | `standalone-job --job-classname learn.flink.advanced.DeploymentModeJob --name ${APP_NAME:-orders} --records ${APP_RECORDS:-30} --rate ${APP_RATE:-2}` | JobManager tự chạy `main()` khi khởi động |

Hai project có network và volume riêng nhưng dùng chung cổng UI 8081. Vì vậy, chạy lần lượt Phần A rồi Phần B và `down` cluster cũ trước khi bật cluster mới.

## 6. Phần A · Session cluster

Mọi lệnh chạy từ thư mục `flink-advanced/02-session-vs-application`.

### A1. Khởi động cluster trước khi có job

```bash
cd flink-advanced/02-session-vs-application
docker compose build jobmanager
docker compose up -d --no-build
bash ../_shared/flink-inspect.sh cluster
```

Đợi kết quả `1 TaskManager, 2 slot tổng, 2 slot trống, 0 job RUNNING`. Cluster đã chạy dù chưa có job nào.

### A2. Nộp hai job vào cùng cluster

```bash
bash ../_shared/flink-job.sh run DeploymentModeJob 1 --name A
bash ../_shared/flink-job.sh run DeploymentModeJob 1 --name B
```

Mỗi lệnh in một dòng `[main]` ngay trong terminal, vì `main()` chạy trong client:

```text
[main] app=A main() is running in JVM org.apache.flink.client.cli.CliFrontend on host a20d6227e66c/172.20.0.2
Job has been submitted with JobID 7dedd6c6ec3fe372444bff7c5c7a7326
```

`CliFrontend` là main class của lệnh `flink run`. Trong lab, client chạy nhờ trong container `jobmanager` cho tiện, nên hostname trùng với JobManager. Đó vẫn là một JVM riêng, tắt ngay sau khi in JobID. Ngoài thực tế, client thường chạy trên máy dev hoặc trong CI.

### A3. Xác nhận hai job dùng chung tài nguyên

```bash
bash ../_shared/flink-inspect.sh cluster
bash ../_shared/flink-job.sh list
docker compose logs --tail 4 taskmanager
```

Kết quả tham chiếu:

```text
Cluster: 1 TaskManager, 2 slot tổng, 0 slot trống, 2 job RUNNING
  TaskManager 172.20.0.3:41713-6c32ff: 2 slot, 0 trống
    slot đã cấp cho job 7dedd6c6ec3fe372444bff7c5c7a7326, managed memory 256 MB
    slot đã cấp cho job a9ddef16ebb307120d764ad1f3f4305f, managed memory 256 MB
taskmanager-1  | mode> app=A tick=14 taskmanager=b1faa26c5b22/172.20.0.3
taskmanager-1  | mode> app=B tick=13 taskmanager=b1faa26c5b22/172.20.0.3
```

Hai job, hai JobMaster, nhưng cùng một TaskManager JVM, mỗi job một slot. Log của hai job xen kẽ trong cùng stdout.

### A4. Job thứ ba tranh slot

```bash
bash ../_shared/flink-job.sh run DeploymentModeJob 1 --name C
```

CLI vẫn trả JobID vì Dispatcher đã nhận job. Cluster không còn slot trống, nên job C chuyển **FAILED** gần như ngay, khoảng 0,1 giây trong lần đo. Cluster đã chạy quá khoảng startup 12 giây, nên ResourceManager standalone không chờ thêm TaskManager. [Bài 03](../03-slots-parallelism/README.md) giải thích hai mốc thời gian này. Mở job C trong UI, tab **Exceptions**, tìm:

```text
NoResourceAvailableException: Could not acquire the minimum required resources.
```

A và B vẫn RUNNING. Trong Session mode, job mới chỉ chạy được khi cluster còn slot.

### A5. Lỗi trong `main()` chỉ dừng client

```bash
bash ../_shared/flink-job.sh run DeploymentModeJob 1 --name D --rate 0
```

Terminal in dòng `[main]` rồi:

```text
org.apache.flink.client.program.ProgramInvocationException: The main method caused an error: --rate must be greater than 0
```

UI không có job D vì `main()` ném lỗi trước `env.execute()`, nên chưa có đồ thị nào được nộp. A và B vẫn chạy, cluster không bị ảnh hưởng.

### A6. TaskManager chết kéo theo mọi job trên nó

```bash
docker compose kill taskmanager
```

Theo dõi UI. Trong lần chạy tham chiếu, sau khoảng 35 giây cả A và B cùng **FAILED**. Lab đặt `restart-strategy.type: none` nên job không tự thử lại. Tab **Exceptions** của mỗi job ghi cùng một nguyên nhân:

```text
JobMasterException: TaskManager with id 172.20.0.3:41713-6c32ff is no longer reachable.
```

Đây là rủi ro dùng chung tài nguyên của Session mode: một sự cố ở TaskManager, chẳng hạn job khác làm hết bộ nhớ, ảnh hưởng mọi job có subtask trên đó.

### A7. Cluster vẫn sống sau khi mọi job lỗi

```bash
docker compose up -d --no-build taskmanager
bash ../_shared/flink-inspect.sh cluster
docker compose ps
```

TaskManager mới đăng ký 2 slot trống. JobManager không khởi động lại: UI vẫn giữ lịch sử của A, B, C và sẵn sàng nhận job mới.

### A8. `main()` chạy trên JobManager, vẫn là session cluster

`flink run` luôn chạy `main()` ở client. Flink 2.3 thêm REST `run-application`: bạn upload JAR, rồi JobManager tự chạy `main()`. Lệnh upload chạy trong container `jobmanager` vì JAR nằm trong image:

```bash
JAR_ID=$(docker compose exec -T jobmanager curl -s \
  -F jarfile=@/opt/flink/usrlib/flink-advanced-labs.jar localhost:8081/jars/upload \
  | jq -r '.filename | split("/") | last')
curl -s -X POST -H 'Content-Type: application/json' \
  "localhost:8081/jars/$JAR_ID/run-application" \
  -d '{"entryClass":"learn.flink.advanced.DeploymentModeJob","programArgsList":["--name","E"]}'
```

REST trả `applicationid` ngay, vì application chạy bất đồng bộ. Đợi vài giây rồi xem `main()` đã chạy ở đâu:

```bash
docker compose logs jobmanager | grep '\[main\]'
curl -s localhost:8081/applications/overview | jq -c '.applications[] | [.name, .status, .jobs]'
```

Kết quả tham chiếu, chỉ giữ phần của E:

```text
jobmanager-1  | [main] app=E main() is running in JVM org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint on host cdc2f9d72e74/172.20.0.2
["learn.flink.advanced.DeploymentModeJob","RUNNING",{"RUNNING":1}]
```

Dòng `[main]` giờ nằm trong log của JobManager, và JVM là entry point của **session** cluster. Các job nộp bằng `flink run` có tên `SingleJobApplication(<tên job>)` trong cùng danh sách, vì cluster chỉ nhận đồ thị chứ không chạy `main()` của chúng.

Gửi lại lệnh `run-application` với `["--name","F","--rate","0"]`. `main()` ném lỗi trong JobManager, application F chuyển `FAILED` và không có job nào, nhưng JobManager vẫn chạy và E không bị ảnh hưởng. So với bước B5 ở Phần B: cùng một lỗi, cùng chạy trên JobManager, nhưng cluster của Application mode sẽ tắt.

Dừng Phần A trước khi sang Phần B:

```bash
docker compose down
```

## 7. Phần B · Application cluster

Khai báo hàm `app` để mọi lệnh Compose trỏ tới `compose.application.yaml`. Hàm còn tăng `slot.request.timeout` lên 60 giây. Lý do: ở Application mode, JobManager nộp job ngay khi khởi động, có thể trước khi TaskManager kịp đăng ký slot.

```bash
app() { FLINK_SLOT_TIMEOUT='60 s' docker compose -f compose.application.yaml "$@"; }
```

### B1. Khởi động là chạy job, không có `flink run`

Lần đầu, cho ứng dụng chạy 600 record ở 2 record/giây, khoảng 5 phút, để có thời gian quan sát:

```bash
APP_RECORDS=600 app up -d --no-build
app logs jobmanager | grep -E '\[main\]|EmbeddedExecutor'
bash ../_shared/flink-inspect.sh cluster
```

Kết quả tham chiếu:

```text
jobmanager-1  | [main] app=orders main() is running in JVM org.apache.flink.container.entrypoint.StandaloneApplicationClusterEntryPoint on host fcafe4f1b55b/172.20.0.2
jobmanager-1  | ... EmbeddedExecutor [] - Submitting Job with JobId=880508f8115bb0e229a06ee531737ec7.
Cluster: 1 TaskManager, 2 slot tổng, 1 slot trống, 1 job RUNNING
```

Dòng `[main]` nằm trong **log của JobManager**, và JVM là `StandaloneApplicationClusterEntryPoint`. `EmbeddedExecutor` cho thấy `execute()` nộp StreamGraph cho Dispatcher ngay trong JVM đó, không qua REST. Nếu lệnh `grep` chưa ra gì, đợi vài giây cho JobManager khởi động xong rồi chạy lại.

### B2. Cluster không nhận job từ bên ngoài

```bash
app exec -T jobmanager flink run -d -c learn.flink.advanced.DeploymentModeJob -p 1 \
  /opt/flink/usrlib/flink-advanced-labs.jar --name extra
curl -s -X POST -H 'Content-Type: application/json' localhost:8081/jobs -d '{}'
```

Lệnh `flink run` vẫn chạy `main()` trong client, nhưng bước nộp thất bại với `JobSubmissionException: Failed to submit ExecutionPlan.` (`ExecutionPlan` là interface chung của StreamGraph và JobGraph). Client thử lại nhiều lần nên lỗi hiện ra sau khoảng một phút. Gọi REST trực tiếp cho thấy lý do:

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

UI ở cổng 8081 không còn truy cập được. **TaskManager vẫn chạy** vì ở standalone, Flink không quản lý tiến trình TaskManager. Nó chỉ liên tục thử kết nối lại JobManager. Trên Kubernetes hoặc YARN native, ResourceManager tự trả TaskManager. Luôn dọn cả cluster trước khi chạy lại:

```bash
app down
```

Nếu bỏ bước này và chạy `app up` lần nữa, TaskManager cũ có thể chưa kịp đăng ký với JobManager mới. Khi thử với timeout 12 giây, cả hai lần chạy lại đều FAILED với `NoResourceAvailableException`. JobManager thoát với mã 1443, Docker hiển thị `Exited (163)`.

### B4. Ứng dụng tự kết thúc thì cluster cũng kết thúc

Lần này dùng mặc định của file Compose: 30 record ở 2 record/giây.

```bash
app up -d --no-build
```

Đợi khoảng 20 giây để job chạy xong, rồi xem:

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

So với Phần A: job của session cluster kết thúc thì cluster vẫn chờ job mới. Ở đây, vòng đời cluster gắn với vòng đời ứng dụng.

### B5. Lỗi trong `main()` làm cluster không khởi động được

```bash
APP_RATE=0 app up -d --no-build
app ps -a
app logs jobmanager | grep -E '\[main\]|must be greater|exit code'
app down
```

JobManager in dòng `[main]`, rồi log có `The main method caused an error: --rate must be greater than 0`, rồi tiến trình thoát với mã 1443, Docker hiển thị `Exited (163)`. Đây là mã chung khi application kết thúc ở trạng thái FAILED. So với A5: cùng một lỗi, nhưng ở Application mode, lỗi làm cả cluster không phục vụ được. Ở Session mode, lỗi chỉ dừng lệnh client.

## 8. Đối chiếu kết quả

| Câu hỏi | Session mode (Phần A) | Application mode (Phần B) |
| --- | --- | --- |
| `main()` chạy trong JVM nào | `CliFrontend`, in ra terminal. Với `run-application` là `StandaloneSessionClusterEntrypoint`, in vào log JobManager | `StandaloneApplicationClusterEntryPoint`, in vào log JobManager |
| Có cần nộp job không | Có, bằng `flink run` hoặc REST | Không. Class và tham số nằm trong lệnh khởi động |
| Nộp thêm job được không | Được, nếu còn slot | Không. REST trả `404 Not found: /jobs` |
| Job kết thúc thì sao | Cluster vẫn chạy, UI giữ lịch sử | JobManager thoát `Exited (0)`, TaskManager standalone vẫn chạy |
| Lỗi trong `main()` | Client báo lỗi hoặc application FAILED, cluster bình thường | JobManager thoát với mã khác 0 |
| TaskManager chết | A và B cùng FAILED | Chỉ ứng dụng của cluster đó bị ảnh hưởng |

**Khi kết quả khác dự đoán:**

- **Phần B báo cổng 8081 đã bị dùng.** Cluster của Phần A còn chạy. Chạy `docker compose down` trong thư mục bài.
- **Ứng dụng FAILED ngay khi khởi động với `NoResourceAvailableException`.** Còn TaskManager của lần chạy trước. Chạy `app down` rồi `app up -d --no-build`.
- **Không thấy dòng `[main]` trong log JobManager.** Kiểm tra `app ps -a`. Nếu JobManager đã thoát và bị xóa, chạy lại `app up` rồi đọc log ngay.
- **A6 mất hơn một phút mới FAILED.** JobManager phát hiện TaskManager mất qua heartbeat, thời gian phụ thuộc lúc kill so với chu kỳ heartbeat. Đợi thêm rồi xem lại **Exceptions**.

## 9. Chọn mode nào

- **Phát triển và thử nghiệm:** Session mode. Cluster có sẵn, nộp và cancel nhanh. Các bài còn lại của khóa học dùng mode này để bạn submit nhiều biến thể của cùng job.
- **Production, job chạy dài:** Application mode. Mỗi ứng dụng có tài nguyên, phiên bản Flink và cấu hình riêng. Lỗi không lan sang ứng dụng khác, và client không phải upload JAR lớn.
- **Nhiều truy vấn ngắn, tương tác:** Session mode, ví dụ SQL Client hoặc SQL Gateway trên một session cluster.

## 10. Tự kiểm tra

1. **Một `System.out.println` đặt trong `TagWithTaskManager.map` in ra ở đâu trong mỗi mode?** Ở cả hai mode, nó in vào stdout của TaskManager, vì `map` luôn chạy trên TaskManager. Chỉ code trong `main()` đổi chỗ chạy.
2. **Trong Application mode, ứng dụng cần đọc file cấu hình nằm trên laptop của bạn trong `main()`. Có được không?** Không, vì `main()` chạy trong JobManager. File phải nằm trong image, trên volume hoặc ở storage mà JobManager truy cập được.
3. **Team có 20 job nhỏ, mỗi job chạy vài phút mỗi giờ. Mode nào tiết kiệm hơn, và đổi lại rủi ro gì?** Session mode tiết kiệm vì không dựng cluster cho mỗi lần chạy. Đổi lại, các job tranh slot và chịu chung sự cố TaskManager hoặc JobManager.

## Kết thúc lab

```bash
docker compose down
app down
```

Nếu đã mở terminal mới, khai báo lại hàm `app` ở Phần B trước khi chạy dòng thứ hai. Hai lệnh xóa container và network của hai project, giữ các volume `flink-state`. Bài này không tạo checkpoint nên không có dữ liệu cần giữ.
