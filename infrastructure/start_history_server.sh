#!/usr/bin/env bash
# Start, stop, or inspect the Spark History Server using pyspark's bundled binaries.
# Usage: ./infrastructure/start_history_server.sh [start|stop|status]
set -euo pipefail

ACTION="${1:-start}"
if [[ "${ACTION}" != "start" && "${ACTION}" != "stop" && "${ACTION}" != "status" ]]; then
  echo "Usage: $0 [start|stop|status]" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="${REPO_DIR:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
PYTHON_BIN="${REPO_DIR}/.venv/bin/python"

if [[ ! -x "${PYTHON_BIN}" ]]; then
  echo "ERROR: ${PYTHON_BIN} not found. Run setup_vm.sh first." >&2
  exit 1
fi

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
SPARK_HOME="$("${PYTHON_BIN}" -c "import pyspark, pathlib; print(pathlib.Path(pyspark.__file__).parent)")"
export SPARK_HOME

EVENT_LOG_DIR="${EVENT_LOG_DIR:-/mnt/kmer_storage/results/spark_event_logs}"
HISTORY_PORT="${HISTORY_PORT:-18080}"

if [[ "${ACTION}" == "start" ]]; then
  mkdir -p "${EVENT_LOG_DIR}"
fi

export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://${EVENT_LOG_DIR} -Dspark.history.ui.port=${HISTORY_PORT}"
if [[ -d "/mnt/spark_tmp" ]]; then
  export SPARK_LOG_DIR="${SPARK_LOG_DIR:-/mnt/spark_tmp/spark_logs}"
else
  export SPARK_LOG_DIR="${SPARK_LOG_DIR:-/tmp/spark_logs}"
fi
export SPARK_PID_DIR="${SPARK_PID_DIR:-/tmp/spark_pids}"
mkdir -p "${SPARK_LOG_DIR}" "${SPARK_PID_DIR}"
unset SPARK_NO_DAEMONIZE || true

exec "${SPARK_HOME}/sbin/spark-daemon.sh" "${ACTION}" org.apache.spark.deploy.history.HistoryServer 1
