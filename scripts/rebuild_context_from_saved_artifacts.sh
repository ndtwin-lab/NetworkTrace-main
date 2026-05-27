#!/usr/bin/env bash
set -euo pipefail

dataset_id="${1:-bras}"

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
bundle_root="$(cd "${script_dir}/.." && pwd)"
results_root="${RESULTS_ROOT:-${2:-${bundle_root}/results}}"
output_dir="${OUTPUT_DIR:-${3:-${bundle_root}/outputs/${dataset_id}}}"
python_bin="${PYTHON:-python}"

PYTHONDONTWRITEBYTECODE=1 \
PYTHONPATH="${bundle_root}/code/src${PYTHONPATH:+:${PYTHONPATH}}" \
  "${python_bin}" \
  "${bundle_root}/code/scripts/build_metric_context_summary.py" \
  --dataset-id "${dataset_id}" \
  --results-root "${results_root}" \
  --output-dir "${output_dir}"
