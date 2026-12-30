#!/usr/bin/env bash
# Backup or restore compact, high-value artifacts between ephemeral NVMe and persistent OS disk.
# Intentionally excludes raw/sequences, processed/sequences, and results/kmer_counts.
# Usage: ./infrastructure/sync_results.sh <backup|restore>
set -euo pipefail

MODE="${1:-}"
if [[ "${MODE}" != "backup" && "${MODE}" != "restore" ]]; then
  echo "Usage: $0 <backup|restore>" >&2
  exit 1
fi

STORAGE_DIR="${STORAGE_DIR:-/mnt/kmer_storage}"
BACKUP_DIR="${BACKUP_DIR:-$HOME/kmer_persistent}"

SUBDIRS=(
  "results/benchmarks"
  "results/genomic_statistics"
  "results/spark_event_logs"
  "processed/datasets"
  "processed/runs"
  "processed/samples"
  "processed/quality_reports"
  "raw/metadata"
)

if [[ "${MODE}" == "backup" ]]; then
  SRC_ROOT="${STORAGE_DIR}"
  DST_ROOT="${BACKUP_DIR}"
else
  SRC_ROOT="${BACKUP_DIR}"
  DST_ROOT="${STORAGE_DIR}"
fi

mkdir -p "${DST_ROOT}"

for rel in "${SUBDIRS[@]}"; do
  src="${SRC_ROOT}/${rel}"
  dst="${DST_ROOT}/${rel}"
  if [[ ! -d "${src}" ]]; then
    echo "[sync_results] Skipping missing directory: ${src}"
    continue
  fi
  mkdir -p "${dst}"
  echo "[sync_results] ${MODE}: ${src}/ -> ${dst}/"
  rsync -a --delete "${src}/" "${dst}/"
done

echo "[sync_results] Done (${MODE}). Persistent backup size:"
du -sh "${BACKUP_DIR}"
