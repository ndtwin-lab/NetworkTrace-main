#!/usr/bin/env bash
set -euo pipefail

run_config="${1:-configs/run_conf.yaml}"

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
bundle_root="$(cd "${script_dir}/.." && pwd)"
datasets_root="${DATASETS_ROOT:-${bundle_root}/datasets}"
dataset_template="${DATASET_TEMPLATE:-${bundle_root}/configs/dataset_template.yaml}"
python_bin="${PYTHON:-python}"

if [[ "${run_config}" != /* ]]; then
  run_config="${bundle_root}/${run_config}"
fi

if [[ "${dataset_template}" != /* ]]; then
  dataset_template="${bundle_root}/${dataset_template}"
fi

PYTHONDONTWRITEBYTECODE=1 \
PYTHONPATH="${bundle_root}/code/src${PYTHONPATH:+:${PYTHONPATH}}" \
  "${python_bin}" \
  "${bundle_root}/code/scripts/run_pipeline.py" \
  --datasets-root "${datasets_root}" \
  --dataset-template "${dataset_template}" \
  --run-config "${run_config}" \
  metrics
