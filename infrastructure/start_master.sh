#!/usr/bin/env bash
# Start, stop, or inspect the Spark Standalone Master using pyspark's bundled binaries.
# Usage: ./infrastructure/start_master.sh [start|stop|status]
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
export PYSPARK_PYTHON="${PYTHON_BIN}"
export PYSPARK_DRIVER_PYTHON="${PYTHON_BIN}"

MASTER_HOST="${MASTER_HOST:-10.0.1.7}"
MASTER_PORT="${MASTER_PORT:-7077}"
MASTER_WEBUI_PORT="${MASTER_WEBUI_PORT:-8080}"

if [[ -d "/mnt/spark_tmp" ]]; then
  export SPARK_LOG_DIR="${SPARK_LOG_DIR:-/mnt/spark_tmp/spark_logs}"
else
  export SPARK_LOG_DIR="${SPARK_LOG_DIR:-/tmp/spark_logs}"
fi
export SPARK_PID_DIR="${SPARK_PID_DIR:-/tmp/spark_pids}"
mkdir -p "${SPARK_LOG_DIR}" "${SPARK_PID_DIR}"
unset SPARK_NO_DAEMONIZE || true

if [[ "${ACTION}" == "start" ]]; then
  exec "${SPARK_HOME}/sbin/spark-daemon.sh" start org.apache.spark.deploy.master.Master 1 \
    --host "${MASTER_HOST}" \
    --port "${MASTER_PORT}" \
    --webui-port "${MASTER_WEBUI_PORT}"
else
  exec "${SPARK_HOME}/sbin/spark-daemon.sh" "${ACTION}" org.apache.spark.deploy.master.Master 1
fi
