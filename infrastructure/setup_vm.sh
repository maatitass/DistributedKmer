#!/usr/bin/env bash
# One-time VM provisioning for Ubuntu 22.04 Azure VMs (MAURINOHDPLA-RG).
# Usage: ./infrastructure/setup_vm.sh <master|worker>
set -euo pipefail

ROLE="${1:-}"
if [[ "${ROLE}" != "master" && "${ROLE}" != "worker" ]]; then
  echo "Usage: $0 <master|worker>" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="${REPO_DIR:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
JAVA_HOME_DIR="/usr/lib/jvm/java-17-openjdk-amd64"

if [[ ! -f "${REPO_DIR}/pyproject.toml" ]]; then
  echo "ERROR: pyproject.toml not found in REPO_DIR=${REPO_DIR}" >&2
  exit 1
fi

echo "[setup_vm] Role=${ROLE}, REPO_DIR=${REPO_DIR}"

PACKAGES=(openjdk-17-jdk-headless git curl rsync)
if [[ "${ROLE}" == "master" ]]; then
  PACKAGES+=(nfs-kernel-server)
else
  PACKAGES+=(nfs-common)
fi

sudo apt-get update -y
sudo apt-get install -y "${PACKAGES[@]}"

if ! command -v uv >/dev/null 2>&1 && [[ ! -x "${HOME}/.local/bin/uv" ]]; then
  echo "[setup_vm] Installing uv..."
  curl -LsSf https://astral.sh/uv/install.sh | sh
fi
export PATH="${HOME}/.local/bin:${PATH}"

BASHRC="${HOME}/.bashrc"
touch "${BASHRC}"
if ! grep -q "JAVA_HOME=${JAVA_HOME_DIR}" "${BASHRC}"; then
  echo "export JAVA_HOME=${JAVA_HOME_DIR}" >> "${BASHRC}"
fi
if ! grep -q 'HOME/.local/bin' "${BASHRC}"; then
  echo 'export PATH="$HOME/.local/bin:$PATH"' >> "${BASHRC}"
fi

export JAVA_HOME="${JAVA_HOME_DIR}"
echo "[setup_vm] Running uv sync in ${REPO_DIR}..."
(
  cd "${REPO_DIR}"
  uv sync
)

echo "[setup_vm] Verifying Java and PySpark..."
"${JAVA_HOME}/bin/java" -version
"${REPO_DIR}/.venv/bin/python" -c "import pyspark; print('pyspark', pyspark.__version__)"
echo "[setup_vm] Done (${ROLE})."
