#!/usr/bin/env bash
# Start, stop, or inspect a Spark Standalone Worker using pyspark's bundled binaries.
# Usage: ./infrastructure/start_worker.sh [start|stop|status]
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
export PYTHONPATH="${REPO_DIR}${PYTHONPATH:+:${PYTHONPATH}}"

detect_private_ip() {
  local ip
  ip="$(ip -4 -o addr show 2>/dev/null | awk '{print $4}' | cut -d/ -f1 | grep '^10\.0\.1\.' | head -n1 || true)"
  if [[ -z "${ip}" ]]; then
    ip="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
  fi
  echo "${ip}"
}

WORKER_HOST="${WORKER_HOST:-$(detect_private_ip)}"
MASTER_IP="${MASTER_IP:-10.0.1.7}"
MASTER_URL="${MASTER_URL:-spark://${MASTER_IP}:7077}"
WORKER_CORES="${WORKER_CORES:-4}"
WORKER_MEMORY="${WORKER_MEMORY:-12g}"
WORKER_WEBUI_PORT="${WORKER_WEBUI_PORT:-8081}"
SPARK_WORK_DIR="${SPARK_WORK_DIR:-/mnt/spark_tmp/worker}"

if [[ "${ACTION}" == "start" ]]; then
  if [[ -z "${WORKER_HOST}" ]]; then
    echo "ERROR: Could not detect private IP. Set WORKER_HOST explicitly." >&2
    exit 1
  fi
  # Keep worker-1 (16 vCPU/31 GiB) out of the worker pool so VM-1..4 remain homogeneous.
  if [[ "${WORKER_HOST}" == "${MASTER_IP}" && "${ALLOW_MASTER_WORKER:-0}" != "1" ]]; then
    echo "ERROR: Refusing to start a Spark Worker on master node (${MASTER_IP}). Set ALLOW_MASTER_WORKER=1 to override." >&2
    exit 1
  fi
fi

if [[ -d "/mnt/spark_tmp" ]]; then
  export SPARK_LOG_DIR="${SPARK_LOG_DIR:-/mnt/spark_tmp/spark_logs}"
else
  export SPARK_LOG_DIR="${SPARK_LOG_DIR:-/tmp/spark_logs}"
fi
export SPARK_PID_DIR="${SPARK_PID_DIR:-/tmp/spark_pids}"
mkdir -p "${SPARK_LOG_DIR}" "${SPARK_PID_DIR}" "${SPARK_WORK_DIR}"
unset SPARK_NO_DAEMONIZE || true

if [[ "${ACTION}" == "start" ]]; then
  exec "${SPARK_HOME}/sbin/spark-daemon.sh" start org.apache.spark.deploy.worker.Worker 1 \
    --host "${WORKER_HOST}" \
    --cores "${WORKER_CORES}" \
    --memory "${WORKER_MEMORY}" \
    --work-dir "${SPARK_WORK_DIR}" \
    --webui-port "${WORKER_WEBUI_PORT}" \
    "${MASTER_URL}"
else
  exec "${SPARK_HOME}/sbin/spark-daemon.sh" "${ACTION}" org.apache.spark.deploy.worker.Worker 1
fi
