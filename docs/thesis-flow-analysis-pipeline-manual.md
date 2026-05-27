# Thesis Manual: Flow-Analysis Pipeline

## Purpose

This manual explains the active flow-analysis pipeline used in this repository for thesis writing, implementation review, and reproducible local execution.

The repository is an evaluation pipeline, not a P4-system implementation. The question it answers is:

> Given one full-trace packet capture, how much completeness and metric accuracy are lost when the same traffic is reconstructed from `1:X` packet sampling instead of from the `1:1` full trace?

That question determines the architecture:

- the `1:1` baseline is always built first;
- every `1:X` result is derived from sampled packets only;
- every sampled result is compared back to the same frozen baseline;
- plotting is downstream-only and does not define methodology.

## Authority

Use these sources in this order when writing, reviewing, or extending the pipeline:

1. `AGENTS.md`
2. `docs/hot/Flow analysis.md`
3. `docs/hot/pipeline-v3.md`
4. `src/network_analysis/`

Interpret them as follows:

- `AGENTS.md` defines repo-wide methodology and operating rules.
- `docs/hot/Flow analysis.md` defines the active metric formulas and zero-duration handling.
- `docs/hot/pipeline-v3.md` defines the intended storage and stage architecture.
- the implementation under `src/network_analysis/` defines the current executable behavior.

For the current codebase, the default runtime path is not the full legacy plotting path. The active default run is:

`dataset_registry -> ingest -> packet_extraction -> flow_construction -> sampling_plan -> sampling -> fragment_mapping -> metrics`

`plot_query` and `plotting` remain auxiliary downstream stages for manual rerendering, not part of the normal pipeline execution path.

## Core Methodology

### Ground truth

The unsampled full trace is the only ground truth.

Rules:

- `1:1` is the baseline.
- Every `1:X` rate is compared only against `1:1`.
- Sampled traces are never treated as baseline truth.
- The baseline is frozen before any sampled-rate work begins.

### Flow definition

Unless explicitly overridden, a flow uses the directional 5-tuple:

- `src_ip`
- `dst_ip`
- `src_port`
- `dst_port`
- `protocol`

The inactivity timeout is fixed at `15` seconds.

Two packets with the same 5-tuple remain in the same flow if the gap is `<= 15` seconds. A new flow starts only when the gap is `> 15` seconds.

### Individual flow metrics

The active metric document defines:

- flow duration = end timestamp - start timestamp
- flow packet size = total packet count
- flow byte size = total byte count
- flow packet sending rate = packet size / duration
- flow byte sending rate = byte size / duration

### Sampling methodology

Sampling is deterministic and global.

The current implementation follows this contract:

- sampling walks the canonical packet stream in dataset-wide `packet_index` order;
- for rate `1:X`, retain the first packet in each consecutive block of `X` packets;
- the sampling counter does not reset per file;
- ineligible packets still advance the counter because sampling is applied before flow-analysis eligibility filtering.

This matters because the thesis argument depends on sampling semantics being fixed and reproducible.

### Cohort methodology

The active metric design separates complete flows into two cohorts using the baseline `1:1` duration:

- short cohort: duration `<= 15s`
- long cohort: duration `> 15s`

The cohort label is inherited from the mother `1:1` flow. Sampling itself is still global.

### Distortion metrics

For each sampled flow fragment mapped to its mother complete flow:

- duration underestimation factor = `sd / cd`
- byte size underestimation factor = `sb / cb` for rows where `sb / cb <= 1`
- byte size overestimation factor = `sb / cb` for rows where `sb / cb >= 1`
- post byte sending-rate underestimation factor = `(sb / sd) / (cb / cd)` for rows where the factor `<= 1`
- post byte sending-rate overestimation factor = `(sb / sd) / (cb / cd)` for rows where the factor `>= 1`
- online byte sending-rate underestimation and overestimation factors are computed from per-second scaled-sampled-byte ratios against the mother flow's ground-truth online byte sending rate, averaged first across retained seconds per sampled flow, and then bucketed by whether that per-flow average is below or above `1`

Here:

- `cd` and `cb` come from the mother complete flow;
- `sd` comes from the sampled fragment duration;
- `sb` is the sampled fragment byte size after multiplying by sampling rate.

### Detection and fragmentation

For the short cohort:

- detection rate = number of sampled flows / number of baseline flows with duration `<= 15s`

For the long cohort:

- fragmentation rate = number of sampled flows / number of baseline flows with duration `> 15s`
- long detection rate = number of detected unique mother complete flows / number of baseline flows with duration `> 15s`
- sflow fragmentation rate = number of sampled flows / number of mother complete flows that those sampled flows map to

Under the long cohort, multiple sampled fragments may map back to one mother complete flow. Each sampled fragment is treated as an independent sampled flow.

### Zero-duration methodology

`Flow analysis.md` now uses one policy:

Interpretation:

- zero-duration mother complete flows are excluded from comparative analyses and from eligible denominators;
- zero-duration sampled flows are excluded from subsequent analyses;
- only sampled fragments with positive sampled duration contribute to detection, fragmentation, and distortion outputs.

The current metrics stage implements this single policy directly.

## Active Runtime And Orchestration

The main orchestration code is in [runtime.py](../code/src/network_analysis/runtime.py).

Core runtime functions:

- `main(argv)`:
  CLI entrypoint used by `scripts/run_pipeline.py`
- `run_batch(config, dry_run=False)`:
  resolves dataset folders and runs one dataset pipeline at a time
- `run_metrics_batch(config, dry_run=False)`:
  reruns only the downstream `metrics` stage for resolved datasets when upstream flow and mapping artefacts already exist and their stage-ledger entries match the current config, dependency chain, and per-stage output contracts
- `run_pipeline(config, dry_run=False)`:
  executes the stage sequence for one dataset
- `_module_sequence_for_run(config)`:
  defines the active default stage order
- `_resolve_stage_output_paths(...)`:
  defines which artefacts each stage must materialize for resume and integrity checks

Methodology enforced by runtime:

- the stage order makes baseline construction happen before sampled-rate work;
- progress bars exist for long-running stages;
- each completed stage is recorded in `stage_ledger.yaml`;
- resume skips only stages whose inputs, config fingerprint, dependency fingerprint, per-stage output contract, and outputs still match;
- plotting is excluded from the default run path so the primary outputs stay values-first.

## Stage Order

### Default execution path

1. `dataset_registry`
2. `ingest`
3. `packet_extraction`
4. `flow_construction`
5. `sampling_plan`
6. `sampling`
7. `fragment_mapping`
8. `metrics`

### Optional auxiliary path

9. `plot_query`
10. `plotting`

These optional stages operate only on already-computed saved outputs.

## Repository Layout

The active runtime expects:

```text
configs/
  dataset_template.yaml
  run_conf.yaml
datasets/
  <dataset-name>/
    *.pcap*
cache/
  staged/
  processed/
results/
  <dataset-name>/
    meta/
    tables/
    plots/
    logs/
```

Interpretation:

- `datasets/` holds immutable raw or archived source captures
- `cache/staged/` holds readable staged captures
- `cache/processed/` holds packet- and flow-scale working artefacts
- `results/.../meta/` holds provenance and run metadata
- `results/.../tables/` holds authoritative analytical outputs
- `results/.../logs/` holds runtime logs
- `results/.../plots/` is auxiliary and may be absent in the default run path

## Configuration Model

The main configuration files are:

- `configs/dataset_template.yaml`
- `configs/run_conf.yaml`

Important methodology-facing fields:

- `methodology.flow_key_fields`
- `methodology.inactivity_timeout_seconds`
- `methodology.duration_cohort_split_seconds`
- `methodology.size_basis`
- `methodology.byte_basis`
- `sampling.rates`
- `sampling.method`
- `sampling.bucket_seconds`
- `sampling.quota_rounding`
- `sampling.selector`

Important runtime-facing fields:

- `runtime.workers`
- `runtime.rate_workers`
- `runtime.partition_workers`
- `runtime.rate_group_size`
- `runtime.chunk_target_rows`
- `runtime.progress_bars`
- `runtime.memory_budget_mb`
- `runtime.polars_threads`
- `runtime.gpu_mode`

`runtime.enable_plots` is now best understood as a legacy/manual plotting toggle. It does not change the default stage sequence.

## Running The Pipeline

Canonical commands:

```bash
PYTHONPATH=src ./.venv/bin/python scripts/run_pipeline.py validate-config
PYTHONPATH=src ./.venv/bin/python scripts/run_pipeline.py plan
PYTHONPATH=src ./.venv/bin/python scripts/run_pipeline.py run
PYTHONPATH=src ./.venv/bin/python scripts/run_pipeline.py metrics
PYTHONPATH=src ./.venv/bin/python scripts/run_pipeline.py clean
```

Recommended operator workflow:

1. Place capture files under `datasets/<dataset-name>/`
2. Run `validate-config`
3. Run `plan`
4. Run `run`
5. Inspect the output tables and `flow_analysis_values.txt`
6. If only downstream scalar analysis changed, run `metrics` to refresh `ground_truth_overview`, `coverage_summary`, `metric_summary`, and `flow_analysis_values.txt` without rebuilding packet and flow stages

Primary user-facing output:

- `results/<dataset>/tables/<dataset>_flow_analysis_values.txt`

Authoritative machine-readable outputs:

- `packet_seconds.parquet`
- `sampling_plan.parquet`
- `flow_fragment_mapping.parquet`
- `ground_truth_overview.parquet`
- `complete_flow_coverage.parquet`
- `coverage_summary.parquet`
- `sampled_fragment_metrics.parquet`
- `metric_summary.parquet`

## Stage-By-Stage Manual

## 1. Dataset Registry

Module:

- [dataset_registry.py](../code/src/network_analysis/dataset_registry.py)

Purpose:

- discover the raw dataset members deterministically
- verify that each file looks like a supported capture wrapper
- persist immutable provenance before staging

Methodology behind the stage:

- the pipeline must know exactly which raw artefacts define the experiment;
- capture format should be inferred from readable bytes where possible, not trusted blindly from suffix alone;
- the methodology settings that affect later interpretation are recorded early with the dataset.

Core functions:

- `run_module(config)`
- `discover_raw_files(config)`
- `infer_capture_details(path)`
- `detect_capture_format(path, compression_type=...)`
- `detect_capture_format_from_header_bytes(header)`

Main output:

- `results/<dataset>/meta/dataset_registry.parquet`

Key fields recorded here:

- dataset id
- raw file path
- raw file size
- capture format hint
- compression type
- flow key
- inactivity timeout
- size basis
- byte basis

## 2. Ingest

Module:

- [ingest.py](../code/src/network_analysis/ingest.py)

Purpose:

- stage immutable readable packet captures for parsing
- preserve source-to-staged provenance
- handle supported wrappers without mutating the raw source area

Methodology behind the stage:

- downstream parsing should read from a stable staged area rather than directly from heterogeneous source wrappers;
- source provenance must survive decompression and archive extraction;
- staging must not alter packet contents beyond wrapper removal.

Core functions:

- `run_module(config)`
- `_stage_registry_row(row, staged_dir)`
- `_build_manifest_row(...)`
- `_build_staged_filename(...)`
- `_infer_staged_capture_format(path)`
- `_sha256_file(path)`

Supported wrappers:

- raw `pcap`
- raw `pcapng`
- `.gz`
- `.xz`
- `.zip`

Main outputs:

- `cache/staged/<dataset>/`
- `results/<dataset>/meta/ingest_manifest.parquet`

## 3. Packet Extraction

Module:

- [packet_extraction.py](../code/src/network_analysis/packet_extraction.py)

Purpose:

- parse staged captures into one canonical packet table
- assign a deterministic global `packet_index`
- build the per-second packet index used by the sampler

Methodology behind the stage:

- all later deterministic sampling depends on canonical packet order;
- the second-level packet index must be derived from the same packet stream as the baseline;
- ineligible packets should remain visible for provenance, even though only eligible packets participate in flow reconstruction.

Core functions:

- `run_module(config)`
- `_extract_packets_from_file(...)`
- `_build_reader_factory(...)`
- `_build_packet_row(...)`
- `_append_packet_row(...)`
- `_update_packet_second_counts(...)`
- `_build_packet_seconds_frame(...)`
- `_flush_packet_batch(...)`

Main outputs:

- `cache/processed/<dataset>/packets.parquet`
- `results/<dataset>/tables/<dataset>_packet_seconds.parquet`
- `results/<dataset>/meta/packet_extraction_manifest.parquet`

Important methodology details:

- packet buckets are defined from packet timestamps in one-second intervals;
- `packet_index` is the canonical within-dataset order used later by deterministic first-of-`N` sampling;
- the canonical packet table still keeps ineligible packets, but the per-second table records both total packet count and flow-eligible packet count.

## 4. Flow Construction

Module:

- [flow_construction.py](../code/src/network_analysis/flow_construction.py)

Purpose:

- reconstruct the complete `1:1` baseline flow table from eligible packets

Methodology behind the stage:

- the baseline is the only ground truth;
- the baseline must be built once, frozen, and reused by every sampling rate;
- the same 15-second inactivity rule used here must also govern sampled-flow reconstruction.

Core functions:

- `run_module(config)`
- `_partition_eligible_packets(...)`
- `_build_flow_parts_from_partitions(...)`
- `_reconstruct_baseline_flows(...)`
- `_start_flow_state(...)`
- `_finalize_flow_row(...)`
- `_assemble_baseline_flows(...)`

Main output:

- `cache/processed/<dataset>/baseline_flows.parquet`

Methodology details:

- packets are hash-partitioned by flow key for bounded reconstruction;
- flows split only when the key changes or the gap exceeds `15` seconds;
- single-packet flows remain valid baseline flows;
- zero-duration baseline flows remain present here and are excluded later by the metrics stage when comparative outputs are built.

## 5. Sampling Plan

Module:

- [sampling_plan.py](../code/src/network_analysis/sampling_plan.py)

Purpose:

- compute deterministic global first-of-`N` metadata for every configured sampling rate

Methodology behind the stage:

- this stage freezes the exact sampling contract before any packets are materialized for sampled rates;
- it separates methodology from execution, which makes the rule inspectable and reproducible.

Core functions:

- `run_module(config)`
- `_selected_packet_count(total_packet_count, sampling_rate)`

Main output:

- `results/<dataset>/tables/<dataset>_sampling_plan.parquet`

Sampling-plan semantics:

- for rate `1:X`, the plan records a dataset-wide first selected packet index and a fixed selection stride `X`;
- selected packets satisfy `(packet_index - first_selected_packet_index) mod selection_stride = 0`;
- the selector is not random: it is deterministic first-of-`N` by canonical `packet_index`;
- the plan is global rather than per-second, so it does not depend on the per-second packet counts.

## 6. Sampling

Module:

- [sampling.py](../code/src/network_analysis/sampling.py)

Purpose:

- materialize sampled packets and sampled flows for every configured rate

Methodology behind the stage:

- sampled flows are reconstructed from sampled packets only;
- the baseline is never used to "fill in" missing sampled packets;
- the `1:1` case is preserved as the exact baseline case.

Core functions:

- `run_module(config)`
- `_materialize_rate_one_outputs(...)`
- `_materialize_rate_group(...)`
- `_reconstruct_sampled_flows_for_rate(...)`
- `_materialize_rate_one_sampled_packets(...)`
- `_materialize_rate_one_sampled_flows(...)`
- `_assemble_sampled_flows(...)`
- `_rate_groups(...)`

Main outputs:

- `cache/processed/<dataset>/sampled_packets/`
- `cache/processed/<dataset>/sampled_flows/`
- `results/<dataset>/meta/sampling_runs.parquet`

Methodology details:

- rate `1` reuses the canonical packet table and baseline flows;
- rates greater than `1` read the sampling plan and select packets second by second;
- sampled packet and byte sizes are later scaled by rate for the distortion formulas;
- sampled durations remain observed durations from sampled packets only.

## 7. Fragment Mapping

Module:

- [fragment_mapping.py](../code/src/network_analysis/fragment_mapping.py)

Purpose:

- map each sampled flow fragment back to exactly one mother complete flow

Methodology behind the stage:

- distortion is defined between a sampled fragment and its mother `1:1` flow;
- long baseline flows may fragment into multiple sampled flows;
- the mapping rule must be deterministic and interval-safe.

Core functions:

- `run_module(config)`
- `_match_sampled_flows_to_complete_flows(...)`

Main output:

- `results/<dataset>/tables/<dataset>_flow_fragment_mapping.parquet`

Matching rule:

1. restrict matches to the same directional 5-tuple
2. find the latest baseline flow with that key whose start time is `<= sampled_start`
3. keep the match only if `sampled_end <= complete_end`

Why this works:

- sampled packets are a subset of the original packet stream;
- sampled-flow reconstruction uses the same timeout;
- therefore a valid sampled fragment must lie inside exactly one mother complete-flow interval.

Validation enforced by the stage:

- every sampled fragment must map to exactly one complete flow;
- the mapped fragment count must equal the sampled flow count for that rate;
- the total matched sampled packets must equal the sampled packet count for that rate.

## 8. Metrics

Module:

- [metrics.py](../code/src/network_analysis/metrics.py)

Purpose:

- compute completeness and distortion outputs from the frozen baseline and the fragment mapping
- persist both machine-readable tables and the thesis-facing text summary

Methodology behind the stage:

- completeness and distortion are not the same unit of analysis and must not be mixed into one ambiguous table;
- completeness is defined over mother complete flows;
- distortion is defined per sampled fragment after mother-flow mapping;
- zero-duration handling follows the single active policy from `Flow analysis.md`.

Core functions:

- `run_module(config)`
- `_build_complete_flow_coverage_frame(...)`
- `_build_coverage_summary(...)`
- `_aggregate_coverage_rows(...)`
- `_build_sampled_fragment_metrics(...)`
- `_materialize_sampled_fragment_metrics_variant(...)`
- `_build_ground_truth_overview(...)`
- `_build_metric_summary(...)`
- `_write_flow_analysis_values_txt(...)`

Authoritative outputs:

- `results/<dataset>/tables/<dataset>_ground_truth_overview.parquet`
- `results/<dataset>/tables/<dataset>_complete_flow_coverage.parquet`
- `results/<dataset>/tables/<dataset>_coverage_summary.parquet`
- `results/<dataset>/tables/<dataset>_sampled_fragment_metrics.parquet`
- `results/<dataset>/tables/<dataset>_metric_summary.parquet`
- `results/<dataset>/tables/<dataset>_flow_analysis_values.txt`

What each table means:

- `ground_truth_overview`:
  dataset-level ground-truth scalar summary over positive-duration complete flows
  with mean, stddev, median, and p95 per metric
- `complete_flow_coverage`:
  one row per complete flow per sampling rate, preserving the denominator
- `coverage_summary`:
  short-flow detection and long-flow fragmentation aggregates
- `sampled_fragment_metrics`:
  one row per sampled fragment mapped to one mother flow
- `metric_summary`:
  mean and standard deviation of the distortion factors
- `flow_analysis_values.txt`:
  the primary user-facing summary for the active single zero-duration policy

Important methodology details implemented here:

- ground-truth overview metrics are derived only from positive-duration complete flows
- ground-truth online byte sending rate is computed as the mean per-second byte count over each complete flow's active second buckets
- ground-truth post byte sending rate is computed per complete flow as `byte_size / duration`, where duration is `floor(end_ts to second) - floor(start_ts to second)`, then summarized across flows
- short-cohort detection denominator comes from baseline short flows
- long-cohort fragmentation denominator comes from baseline long flows
- long-cohort detection denominator comes from baseline long flows
- sampled byte sizes use the scaled sampled estimates
- duration uses second-aligned `sampled / complete`
- exact `1.0` byte-size and post-rate factors are excluded from both overestimation and underestimation buckets
- byte-size and post-rate proportions are computed against the total sampled-flow denominator after zero-duration filtering
- online byte-rate factors are computed from per-second ratios `scaled_sampled_bytes_in_second / complete_online_flow_byte_sending_rate`
- seconds with `0/0` scaled-sampled-vs-complete bytes or exact per-second factor `1.0` are excluded
- for each sampled flow, retained per-second factors `< 1.0` are averaged into the underestimation factor and retained per-second factors `> 1.0` are averaged into the overestimation factor
- online byte-rate proportions are computed against the total sampled-flow denominator after zero-duration filtering
- zero-duration mother flows are excluded; zero-duration sampled fragments are excluded from subsequent analyses

The short-flow invariant also remains enforced:

- if a mother complete flow has duration `<= 15s`, `sampled_fragment_count` must not exceed `1`

## 9. Optional Plot Query

Module:

- [plot_query.py](../code/src/network_analysis/plot_query.py)

Purpose:

- derive plot-specific parquet tables from already-saved authoritative outputs

Methodology behind the stage:

- plotting is derived, not authoritative;
- the default pipeline does not need distributions to report the required scalar outputs;
- when plot-query is used manually, it should consume the single current methodology directly.

Core functions:

- `run_module(config)`
- `_build_detection_rate_query_frame(...)`
- `_build_fragmentation_rate_query_frame(...)`
- `_build_value_histogram_query_frame(...)`
- `_build_scatter_query_frame(...)`

## 10. Optional Plotting

Module:

- [plotting.py](../code/src/network_analysis/plotting.py)

Purpose:

- render SVGs from saved plot-query parquet tables

Methodology behind the stage:

- plotting must not recompute baseline logic, sampling logic, or distortion formulas;
- it is a presentation layer only.

Core functions:

- `run_module(config)`
- `replot_saved_results(...)`
- `_render_plot_query_tables(...)`
- `_load_plot_query_frame(...)`
- `_render_plot_query_frame(...)`

This stage is not required for the default thesis-value run path.

## Output Interpretation

For thesis writing, the most important files are:

- `ground_truth_overview.parquet`
- `coverage_summary.parquet`
- `metric_summary.parquet`
- `flow_analysis_values.txt`

Read them as follows:

- `ground_truth_overview` tells you the absolute `1:1` baseline distributions:
  duration, byte size, online byte sending rate, and post byte sending rate,
  each summarized by mean, stddev, median, and p95
- `coverage_summary` tells you completeness:
  short-flow detection, long-flow fragmentation, long-flow detection, sflow fragmentation,
  and the sampled-flow over/under proportions for byte size, post byte sending rate, and online byte sending rate
- `metric_summary` tells you distortion-factor distributions:
  mean and standard deviation
- `flow_analysis_values.txt` gives the same information in a report-friendly text layout, grouped by sampling rate under the active zero-duration policy

## Practical Writing Guidance

When describing results, always state:

- dataset name
- `1:1` baseline as ground truth
- sampling rate
- whether the metric is packet-based or byte-based
- whether the statement is about completeness or distortion
- that zero-duration mother flows and zero-duration sampled fragments were excluded from subsequent comparative analyses

Do not write sampled results as if they were free-standing. Every claim should remain anchored to the frozen `1:1` baseline.
