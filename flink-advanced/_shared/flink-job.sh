#!/usr/bin/env bash
set -eu

# Run from the individual lab directory so Compose selects that lab's project.
case "${1:-}" in
  run)
    shift
    job_class="${1:?Supply the short Java class name}"
    parallelism="${2:?Supply the job parallelism}"
    shift 2
    exec docker compose exec -T jobmanager flink run -d \
      -c "learn.flink.advanced.$job_class" -p "$parallelism" \
      /opt/flink/usrlib/flink-advanced-labs.jar "$@"
    ;;
  *)
    exec docker compose exec -T jobmanager flink "$@"
    ;;
esac
