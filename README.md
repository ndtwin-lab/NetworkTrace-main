# Network Trace Code

This folder contains the code path used for the analytic framework.

## Scope

The framework is the conditional factor framework built around:

- `FDR`, `FDR(S)`, `FDR(LwF)`, `FDR(Lw/oF)`;
- `FDUF`;
- `FSOF` / `FSUF`;
- `PAFSROF` / `PAFSRUF`;
- `OPSFSROF` / `OPSFSRUF`;
- the percentage aggregates such as `PFOFS`, `PFUFS`, `PFOPAFSR`, and `PFUOPSFSR`.

The core implementation snapshot is under:

```text
code/src/network_analysis/metrics.py
```

The paper-facing context helper is:

```text
code/scripts/build_metric_context_summary.py
```

The methodology text used to define the old analysis terminology is copied under:

```text
docs/Flow analysis.md
docs/thesis-flow-analysis-pipeline-manual.md
docs/pipeline-v3.md
```

## What Is Not Included

This bundle does not copy raw packet traces, packet-scale Parquet artifacts, cache files, or generated result tables. It points back to the repository-level `results/` and `cache/` directories when wrappers are run.

## Rebuild Context Summaries From Saved Artifacts

Use this when the old summary Parquet artifacts already exist, such as for `bras` and `onu` in the current checkout:

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e ".[test]"
bash scripts/rebuild_context_from_saved_artifacts.sh bras
```

The wrapper writes to:

```text
outputs/<dataset-id>/
```

It requires these saved old-framework inputs:

```text
results/<dataset-id>/tables/<dataset-id>_coverage_summary.parquet
results/<dataset-id>/tables/<dataset-id>_metric_summary.parquet
results/<dataset-id>/tables/<dataset-id>_sampled_fragment_metrics.parquet
results/<dataset-id>/tables/<dataset-id>_ground_truth_overview.parquet
```

If the saved artifacts live outside this repository, pass their root as the second argument:

```bash
bash scripts/rebuild_context_from_saved_artifacts.sh bras /path/to/results
```

## Rerun The Old Metrics Stage

Use this only when the upstream packet, baseline-flow, sampling, and fragment-mapping artifacts already exist and you intentionally want to refresh old-framework outputs:

```bash
bash scripts/rebuild_metrics_stage.sh configs/run_conf.yaml
```

This can overwrite old-framework outputs under the configured `results/<dataset-id>/tables/`. It does not run the newer residual scripts.

The metrics-stage wrapper assumes these standalone paths unless environment variables override them:

```text
datasets/                         via DATASETS_ROOT
configs/dataset_template.yaml      via DATASET_TEMPLATE
```

## Test

Run the copied focused tests with:

```bash
python -m pytest -q
```

