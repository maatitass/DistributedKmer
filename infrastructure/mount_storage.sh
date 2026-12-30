#!/usr/bin/env bash
# Mount ephemeral Azure NVMe disks and configure/mount shared NFS storage.
# Safe to run on every VM start (after Stop/Deallocate wipes local NVMe disks) and idempotent.
# Usage: ./infrastructure/mount_storage.sh <master|worker>
set -euo pipefail

ROLE="${1:-}"
if [[ "${ROLE}" != "master" && "${ROLE}" != "worker" ]]; then
  echo "Usage: $0 <master|worker>" >&2
  exit 1
fi

MASTER_IP="${MASTER_IP:-10.0.1.7}"
SUBNET_CIDR="${SUBNET_CIDR:-10.0.1.0/24}"
STORAGE_DIR="${STORAGE_DIR:-/mnt/kmer_storage}"
SPARK_TMP_DIR="${SPARK_TMP_DIR:-/mnt/spark_tmp}"
OWNER_USER="${OWNER_USER:-$USER}"

# Return unmounted ephemeral Azure NVMe whole disks sorted by device name.
# Never touches nvme0n1 (MSFT NVMe Accelerator OS disk).
detect_ephemeral_nvme() {
  local line dev model mounted
  while IFS= read -r line; do
    dev="$(awk '{print $1}' <<< "${line}")"
    model="$(cut -d' ' -f2- <<< "${line}")"
    if [[ "${model}" != *"Microsoft NVMe Direct Disk"* ]]; then
      continue
    fi
    mounted="$(lsblk -nr -o MOUNTPOINTS "/dev/${dev}" | grep -v '^$' || true)"
    if [[ -n "${mounted}" ]]; then
      continue
    fi
    echo "/dev/${dev}"
  done < <(lsblk -dn -o NAME,MODEL | sort)
}

format_and_mount() {
  local dev="$1"
  local mount_point="$2"

  sudo mkdir -p "${mount_point}"
  if mountpoint -q "${mount_point}"; then
    echo "[mount_storage] ${mount_point} is already mounted; skipping."
    return 0
  fi

  local fs_type
  fs_type="$(sudo blkid -o value -s TYPE "${dev}" 2>/dev/null || true)"
  if [[ -z "${fs_type}" ]]; then
    echo "[mount_storage] Formatting ${dev} as ext4..."
    sudo mkfs.ext4 -F -m 1 "${dev}"
  else
    echo "[mount_storage] Reusing existing ${fs_type} filesystem on ${dev}."
  fi

  echo "[mount_storage] Mounting ${dev} -> ${mount_point}"
  sudo mount -o noatime "${dev}" "${mount_point}"
  sudo chown -R "${OWNER_USER}:${OWNER_USER}" "${mount_point}"
}

if [[ "${ROLE}" == "master" ]]; then
  mapfile -t nvme_disks < <(detect_ephemeral_nvme)

  if ! mountpoint -q "${STORAGE_DIR}"; then
    if [[ "${#nvme_disks[@]}" -lt 1 ]]; then
      echo "ERROR: No unmounted ephemeral NVMe disk found for ${STORAGE_DIR}." >&2
      lsblk -o NAME,SIZE,MODEL,MOUNTPOINTS >&2
      exit 1
    fi
    format_and_mount "${nvme_disks[0]}" "${STORAGE_DIR}"
    nvme_disks=("${nvme_disks[@]:1}")
  else
    echo "[mount_storage] ${STORAGE_DIR} is already mounted; skipping."
  fi

  if ! mountpoint -q "${SPARK_TMP_DIR}"; then
    if [[ "${#nvme_disks[@]}" -ge 1 ]]; then
      format_and_mount "${nvme_disks[0]}" "${SPARK_TMP_DIR}"
    else
      echo "[mount_storage] WARNING: Only 1 ephemeral NVMe found; using ${SPARK_TMP_DIR} on current filesystem." >&2
      sudo mkdir -p "${SPARK_TMP_DIR}"
      sudo chown -R "${OWNER_USER}:${OWNER_USER}" "${SPARK_TMP_DIR}"
    fi
  else
    echo "[mount_storage] ${SPARK_TMP_DIR} is already mounted; skipping."
  fi

  mkdir -p "${STORAGE_DIR}/results/spark_event_logs" "${SPARK_TMP_DIR}/spark_logs" "${SPARK_TMP_DIR}/worker"

  EXPORT_LINE="${STORAGE_DIR} ${SUBNET_CIDR}(rw,sync,no_subtree_check)"
  if ! grep -Fqx "${EXPORT_LINE}" /etc/exports 2>/dev/null; then
    echo "[mount_storage] Adding NFS export: ${EXPORT_LINE}"
    echo "${EXPORT_LINE}" | sudo tee -a /etc/exports >/dev/null
  fi
  sudo systemctl enable --now nfs-kernel-server
  sudo exportfs -ra
  echo "[mount_storage] NFS export active for ${SUBNET_CIDR}."
else
  mapfile -t nvme_disks < <(detect_ephemeral_nvme)
  if ! mountpoint -q "${SPARK_TMP_DIR}"; then
    if [[ "${#nvme_disks[@]}" -ge 1 ]]; then
      format_and_mount "${nvme_disks[0]}" "${SPARK_TMP_DIR}"
    else
      echo "[mount_storage] WARNING: No unmounted ephemeral NVMe found; creating ${SPARK_TMP_DIR} on OS disk." >&2
      sudo mkdir -p "${SPARK_TMP_DIR}"
      sudo chown -R "${OWNER_USER}:${OWNER_USER}" "${SPARK_TMP_DIR}"
    fi
  else
    echo "[mount_storage] ${SPARK_TMP_DIR} is already mounted; skipping."
  fi
  mkdir -p "${SPARK_TMP_DIR}/spark_logs" "${SPARK_TMP_DIR}/worker"

  sudo mkdir -p "${STORAGE_DIR}"
  if mountpoint -q "${STORAGE_DIR}"; then
    echo "[mount_storage] NFS ${STORAGE_DIR} is already mounted; skipping."
  else
    echo "[mount_storage] Mounting NFS ${MASTER_IP}:${STORAGE_DIR} -> ${STORAGE_DIR}"
    sudo mount -t nfs -o rw,vers=4 "${MASTER_IP}:${STORAGE_DIR}" "${STORAGE_DIR}"
  fi
fi

df -h "${STORAGE_DIR}" "${SPARK_TMP_DIR}"
