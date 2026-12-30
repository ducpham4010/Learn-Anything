#!/usr/bin/env bash
set -eu

# Chạy từ thư mục của bài để Compose chọn đúng project của bài đó.
case "${1:-}" in
  run)
    shift
    job="${1:?Thiếu tên job, ví dụ anatomy}"
    parallelism="${2:?Thiếu parallelism}"
    shift 2
    exec docker compose exec -T jobmanager flink run -d \
      -p "$parallelism" -py "/jobs/$job.py" "$@"
    ;;
  *)
    exec docker compose exec -T jobmanager flink "$@"
    ;;
esac
