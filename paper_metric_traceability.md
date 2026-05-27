# Paper Metric Traceability

This file maps the IEEE GLOBECOM paper's old analytic-framework terminology to the isolated code snapshot.

## Primary Source Code

```text
code/src/network_analysis/metrics.py
```

## Output Artifacts

The old framework produces these result files:

```text
results/<dataset-id>/tables/<dataset-id>_ground_truth_overview.parquet
results/<dataset-id>/tables/<dataset-id>_complete_flow_coverage.parquet
results/<dataset-id>/tables/<dataset-id>_coverage_summary.parquet
results/<dataset-id>/tables/<dataset-id>_sampled_fragment_metrics.parquet
results/<dataset-id>/tables/<dataset-id>_metric_summary.parquet
results/<dataset-id>/tables/<dataset-id>_flow_analysis_values.txt
```

## Metric Mapping

| Paper term | Source artifact | Source column / aggregate | Source function |
| --- | --- | --- | --- |
| Ground-truth duration, size, online rate, post rate overview | `ground_truth_overview.parquet` | `metric_name`, `mean`, `stddev`, `median`, `p95` | `_build_ground_truth_overview(...)` |
| FDR / FDR(S) | `coverage_summary.parquet` | `flow_detection_rate` | `_build_coverage_summary(...)` |
| FDR(LwF) | `coverage_summary.parquet` | `long_flow_detection_rate` | `_build_coverage_summary(...)` |
| FDR(Lw/oF) / fragmentation diagnostics | `coverage_summary.parquet` | `flow_fragmentation_rate`, `sflow_fragmentation_rate` | `_build_coverage_summary(...)` |
| FDUF | `metric_summary.parquet` and `sampled_fragment_metrics.parquet` | `flow_duration_underestimation_factor` | `_build_sampled_fragment_metrics_for_rate(...)`, `_build_metric_summary(...)` |
| FSUF | `metric_summary.parquet` and `sampled_fragment_metrics.parquet` | `flow_byte_size_underestimation_factor` | `_build_sampled_fragment_metrics_for_rate(...)`, `_build_metric_summary(...)` |
| FSOF | `metric_summary.parquet` and `sampled_fragment_metrics.parquet` | `flow_byte_size_overestimation_factor` | `_build_sampled_fragment_metrics_for_rate(...)`, `_build_metric_summary(...)` |
| PAFSRUF | `metric_summary.parquet` and `sampled_fragment_metrics.parquet` | `post_flow_byte_sending_rate_underestimation_factor` | `_build_sampled_fragment_metrics_for_rate(...)`, `_build_metric_summary(...)` |
| PAFSROF | `metric_summary.parquet` and `sampled_fragment_metrics.parquet` | `post_flow_byte_sending_rate_overestimation_factor` | `_build_sampled_fragment_metrics_for_rate(...)`, `_build_metric_summary(...)` |
| OPSFSRUF | `metric_summary.parquet` and `sampled_fragment_metrics.parquet` | `online_flow_byte_sending_rate_underestimation_factor` | `_build_sampled_fragment_metrics_for_rate(...)`, `_build_metric_summary(...)` |
| OPSFSROF | `metric_summary.parquet` and `sampled_fragment_metrics.parquet` | `online_flow_byte_sending_rate_overestimation_factor` | `_build_sampled_fragment_metrics_for_rate(...)`, `_build_metric_summary(...)` |
| PFOFS / PFUFS | `coverage_summary.parquet` | `flow_byte_size_overestimation_proportion`, `flow_byte_size_underestimation_proportion` | `_build_coverage_summary(...)` |
| PFOPAFSR / PFUPAFSR | `coverage_summary.parquet` | `post_flow_byte_sending_rate_overestimation_proportion`, `post_flow_byte_sending_rate_underestimation_proportion` | `_build_coverage_summary(...)` |
| PFOOPSFSR / PFUOPSFSR | `coverage_summary.parquet` | `online_flow_byte_sending_rate_overestimation_proportion`, `online_flow_byte_sending_rate_underestimation_proportion` | `_build_coverage_summary(...)` |
| Report-friendly scalar text | `flow_analysis_values.txt` | plain-text render of ground-truth, coverage, and metric summaries | `_write_flow_analysis_values_txt(...)` |

## Interpretation Boundary

These old-framework factor rows are conditional on sampled fragments that exist and fall into the underestimation or overestimation bucket. They are useful for reproducing the paper's old tables and terminology, but they are not full-denominator error metrics.

For newer denominator-aware analysis, use the separate full-denominator, residual, and signed-error scripts outside this bundle.
