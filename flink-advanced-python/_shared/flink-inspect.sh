#!/usr/bin/env bash
set -euo pipefail

# Đọc Flink REST API và in quan hệ TaskManager -> slot, vertex -> subtask, subtask -> thread.
# Cần curl và jq trên máy host. Đặt FLINK_UI_PORT nếu cluster không dùng cổng 8081.
#
#   flink-inspect.sh cluster          TaskManager, slot tổng và slot trống
#   flink-inspect.sh job [JOB_ID]     Vertex (task), edge, subtask và TaskManager chạy subtask
#   flink-inspect.sh threads          Thread của từng subtask trên mỗi TaskManager
#   flink-inspect.sh python           Python worker trong mỗi container taskmanager của bài hiện tại
#
# Nếu bỏ JOB_ID, script chọn job RUNNING đầu tiên.

API="http://localhost:${FLINK_UI_PORT:-8081}"
get() { curl -fsS "$API$1"; }

running_job() {
  get /jobs/overview | jq -r '[.jobs[] | select(.state == "RUNNING")][0].jid // empty'
}

case "${1:-}" in
  cluster)
    get /overview | jq -r '"Cluster: \(.taskmanagers) TaskManager, \(."slots-total") slot tổng, \(."slots-available") slot trống, \(."jobs-running") job RUNNING"'
    for tm in $(get /taskmanagers | jq -r '.taskmanagers[].id'); do
      get "/taskmanagers/$tm" | jq -r '
        "  TaskManager \(.id): \(.slotsNumber) slot, \(.freeSlots) trống",
        (.allocatedSlots[]? | "    slot đã cấp cho job \(.jobId), managed memory \(.resource.managedMemory) MB")'
    done
    ;;
  job)
    job="${2:-$(running_job)}"
    if [ -z "$job" ]; then
      echo "Không có job RUNNING. Truyền JOB_ID: flink-inspect.sh job <JOB_ID>" >&2
      exit 1
    fi
    details="$(get "/jobs/$job")"
    echo "$details" | jq -r '"Job \"\(.name)\" \(.jid) \(.state)",
      "Số vertex (task): \(.vertices | length). Số subtask: \([.vertices[].parallelism] | add)"'
    get "/jobs/$job/plan" | jq -r --argjson d "$details" '
      ($d.vertices | map({key: .id, value: .name}) | from_entries) as $names
      | [.plan.nodes[] | select(.inputs != null) | .id as $to | .inputs[]
         | "  Edge: \($names[.id]) --\(.ship_strategy)--> \($names[$to])"]
      | reverse | .[]'
    for vertex in $(echo "$details" | jq -r '.vertices[].id'); do
      get "/jobs/$job/vertices/$vertex" | jq -r '
        "Vertex \"\(.name)\", parallelism \(.parallelism)",
        (.subtasks[] | "  subtask \(.subtask) attempt \(.attempt) \(.status) trên TaskManager \(."taskmanager-id")")'
    done
    ;;
  threads)
    for tm in $(get /taskmanagers | jq -r '.taskmanagers[].id'); do
      echo "TaskManager $tm"
      get "/taskmanagers/$tm/thread-dump" | jq -r '.threadInfos[].threadName' \
        | grep -E ' \([0-9]+/[0-9]+\)#[0-9]+$' \
        | grep -vE '^(OutputFlusher for|Time Trigger for|System Time Trigger for|Legacy Source Thread)' \
        | sort | sed 's/^/  thread: /' || echo "  (không có task thread)"
    done
    ;;
  python)
    for container in $(docker compose ps -q taskmanager); do
      docker inspect --format '{{.Name}}' "$container" | sed 's|^/|Container |'
      docker exec "$container" ps -eo pid,rss,args \
        | awk '/pyflink.fn_execution.beam.beam_boot/ && !/awk/ {printf "  Python worker pid=%s, RAM %d MB\n", $1, $2/1024; n++}
               END {if (!n) print "  (không có Python worker)"}'
    done
    ;;
  *)
    echo "Dùng: $0 cluster | job [JOB_ID] | threads | python" >&2
    exit 2
    ;;
esac
