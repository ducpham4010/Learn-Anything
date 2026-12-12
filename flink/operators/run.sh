#!/usr/bin/env bash
# Chạy một demo trên MiniCluster trong JVM local, không cần Flink cluster.
# Dùng: ./run.sh MapDemo [--tham-so gia-tri ...]
set -euo pipefail
cd "$(dirname "$0")"

if [ $# -eq 0 ]; then
  echo "Dùng: ./run.sh <Demo> [tham số]. Các demo có sẵn:"
  ls src/main/java/learn/flink/operators | grep 'Demo\.java$' | sed 's/\.java$//; s/^/  /'
  exit 1
fi

demo="$1"
shift
mvn -q compile dependency:build-classpath \
  -Dmdep.includeScope=runtime -Dmdep.outputFile=target/classpath.txt
exec java ${JAVA_OPTS:-} -cp "target/classes:$(cat target/classpath.txt)" "learn.flink.operators.$demo" "$@"
