# Pipeline v3 Proposal

## Purpose

This document proposes the next architecture target for this repository.

It is driven by two inputs:

1. the new methodology and metric definitions in `docs/hot/Flow analysis.md`; and
2. the format and core pipeline design principles established by `docs/frozen/pipeline-v2.md`.

The goal of `pipeline-v3` is not to discard the current program.
It is to redesign it so that:

- the methodology change is explicit rather than silent;
- the runtime stays ground-truth-first and local-first;
- memory use remains conservative on a single machine;
- safe parallelism is introduced only where the baseline contract is already frozen; and
- reported outputs align with the new short-flow versus long-flow analysis model.

This is a proposed target architecture, not a statement that the repository already behaves this way.

---

## Document Status And Naming

### Status

This file is a proposed hot architecture target.

It supersedes the current implementation target only after the repository is updated to match it.

### Versioning rule

The methodology described in `docs/hot/Flow analysis.md` changes metric semantics, sampling semantics, and reporting units.

Therefore `pipeline-v3` must be treated as a versioned methodology-and-architecture step, not as a purely operational refactor.

Discard any legacy implementations and focus on aligning the program with v3 pipeline. Any legacy compatibilities should not be considered in consideration of code simplicity.

---

## Design Principles

### 1. Ground-truth first remains fixed

The `1:1` complete-flow reconstruction remains the only ground-truth baseline.
Every sampled result is still evaluated against that frozen baseline.

### 2. Methodology changes must be explicit

`pipeline-v3` must not pretend that the new metrics are equivalent to the current `pipeline-v2` metrics.
If ratio direction, sampling rule, or scoring unit changes, the version tag must change too.

### 3. Serial baseline, parallel sampled work

Baseline reconstruction stays single-contract and conservative.
Parallelism is introduced only after the baseline and its derived indexes are frozen.

### 4. Memory budget is a first-class constraint

The design must remain stable on a local machine around:

- `32 GB RAM`
- limited open-file budget
- conservative CPU thread counts

Prefer bounded scans, partitioned writes, and one frozen baseline over clever but memory-heavy plans.

### 5. Keep one canonical packet table, add small derived indexes

The packet table remains the canonical packet-scale artefact.
New acceleration data should be lightweight derived indexes, not duplicate packet-scale tables for every stage.

### 6. Fragmentation must be first-class

The new methodology distinguishes:

- complete-flow completeness denominators; and
- sampled-flow fragment distortion rows.

The architecture must represent both directly instead of forcing them into one ambiguous row model.

### 7. Thin orchestration still applies

The runtime schedules stages, enforces memory and resume rules, and records manifests.
It must not hide metric semantics or sampling formulas inside orchestration code.

### 8. Determinism before throughput

When sampling selection uses randomness or second-local ordering, the exact rule, seed, and rounding policy must be recorded.

### 9. Plotting remains downstream-only

Plots and report summaries may reshape authoritative tables, but they must not redefine the methodology.

### 10. Visible progress is mandatory

Every long-running stage must expose visible progress so the pipeline never appears hung during packet-scale work.

Preferred behaviour:

- one stage-level progress bar for every major module;
- nested progress bars for long substeps such as per-file, per-rate, or per-partition work;
- elapsed time and processed-unit counts at minimum;
- ETA whenever the total unit count is known.

---

## Methodology Delta Versus Current Pipeline

The current implementation already matches several core requirements:

- directional 5-tuple baseline flow key by default;
- `15` second inactivity timeout;
- `1:1` baseline-first execution;
- baseline flow start and end timestamps;
- packet and byte counts on flows; and
- packet and byte sending rates.

The important mismatches are below.

| Area | Current pipeline | New methodology in `Flow analysis.md` | `pipeline-v3` response |
| --- | --- | --- | --- |
| Sampling unit | Global systematic sampler over the canonical packet stream. | Sampling is defined globally: for rate `1:X`, retain the first packet in each consecutive block of `X` packets. | Keep the sampler explicit in config and artefacts and preserve dataset-wide packet-order semantics. |
| Size metric under sampling | Uses estimated size: `observed_sampled_count * rate`. | Sampled packet and byte size are both defined as observed sampled flow size multiplied by the sampling rate. | Keep scaled sampled-flow size estimates as the authoritative v3 size inputs for both packet and byte metrics. |
| Distortion ratio direction | Current factors mostly use sampled-or-estimated value divided by baseline value. | New distortion factors use complete-flow value divided by sampled-flow value. | Define a new v3 ratio family rather than reusing v2 columns with new meaning. |
| Duration cohorts | No primary split at `<= 15s` versus `> 15s`. | Baseline flows must be separated into short and long cohorts using the `1:1` duration. | Add explicit baseline-duration cohort labels to every authoritative row. |
| Long-flow reporting | Fragmentation may appear implicitly when sampled rows duplicate a baseline flow, but it is not the primary reporting unit. | Long flows require explicit fragmentation reporting: `sampled flow count / total complete flow count`. | Add a complete-flow coverage table plus fragment-count fields and long-flow summary outputs. |
| Summary statistics | Current downstream plots focus on detection, histograms, and percentile summaries. | Distortion factors are to be reported as distributions summarized by mean and standard deviation. | Add rate-and-cohort summary tables with mean and standard deviation for each distortion factor. |
| Sampling-rule ambiguity | The global sampler is fully specified today. | Sampling must apply before eligibility filtering, advance across file boundaries, and keep the first packet in each `X`-packet block. | Keep counting scope and selector metadata explicit in config and the sampling-plan artefact. |

### Required ambiguity resolution

The new methodology is now fixed in two places and `pipeline-v3` must keep them explicit in config:

1. counting scope:
   sampling advances over the dataset-wide canonical packet order and does not reset per file; ineligible packets still count.
2. packet choice:
   deterministic first-of-`X` by ascending canonical `packet_index`

Presentation rule for distortion factors:

- store authoritative distortion factors as raw ratios;
- present them as percentages with two decimal places in reports and text summaries, for example `123.46%`.


---

## Current Pipeline Assessment

### What is already strong

The current program already has a useful foundation:

- one canonical dataset-root entrypoint;
- dataset-scoped outputs;
- explicit baseline flow construction;
- bounded packet extraction flushes;
- bounded hash-partitioned baseline flow reconstruction;
- persisted non-`1:x` sampled packet and sampled flow artefacts plus a structured sampling manifest;
- a thin runtime with resume and integrity checks;
- explicit memory budget and Polars thread controls; and
- a clean separation between row-level metric tables and report-layer summary exports.

### Implemented runtime and sampling hardening

The current implementation now also enforces these operational rules:

- `baseline` and `run` share resume identity for common stages; the stage config hash no longer depends on the planned module list;
- planned modules remain recorded in the stage ledger and run manifest for observability, and the run manifest records the active `execution_mode`;
- stage-ledger resume uses per-stage output contract versions, and standalone metrics refresh first verifies every upstream stage through `fragment_mapping` against the current config, dependency chain, output contract, and readable outputs;
- sampling-plan generation resolves the total packet count from `packet_extraction_manifest.total_packets` first and falls back to Parquet metadata before any packet-table scan;
- sampling exposes `runtime.sampling_memory_mode = standard | auto | low_memory` together with `runtime.sampling_auto_low_memory_packet_threshold`;
- `auto` sampling memory mode resolves from `packet_extraction_manifest.total_packets` first and falls back to canonical packet row count only when needed;
- when low-memory sampling is active, the effective runtime profile is forced to `rate_group_size = 1`, `rate_workers = 1`, and `chunk_target_rows <= 100000`, and the activation is logged; and
- low-memory sampled-packet fanout reads the canonical packet Parquet through bounded PyArrow row batches with an explicit column projection rather than a Polars lazy batch scanner; and
- heavy PyArrow helpers are imported lazily inside the specific Parquet read/write operations that need them, so pipeline planning can reach resume checks without loading PyArrow/NumPy first; and
- fragment mapping now hash-partitions baseline and sampled flow tables by the configured flow key, maps each sampled rate partition-by-partition, and validates mapped fragment and packet counts incrementally instead of materialising one global as-of join; and
- metrics no longer rescans canonical packets for the ground-truth online-rate overview, complete-flow coverage is written from `complete_flow_id` partitions, summary tables are aggregated from bounded Parquet row batches, and packet-to-flow byte-per-second aggregation is hash-partitioned by flow key before each as-of join; and
- coverage and metric summary aggregation now streams Parquet row batches with small in-process counters instead of collecting the full row-level coverage table; and
- normal and metrics-only reruns preserve metrics outputs from the same config, dependency fingerprint, and output contract so valid row-level coverage or fragment metrics can be reused for summary recovery; and
- the `1:1` case no longer writes duplicate sampled-packet or sampled-flow parquet artefacts: `sampling_runs.parquet` points `1x` packet reads at `packets.parquet` and `1x` flow identity at `baseline_flows.parquet`, `complete_flow_coverage.parquet` keeps the row-level `1x` view, and `sampled_fragment_metrics.parquet` skips `1x` row materialization.

### What is not aligned with the new methodology

The current implementation should be treated as a strong `pipeline-v2` base, but not as a correct implementation of the new methodology.

The main gaps are:

- no per-second sampling stage contract;
- no authoritative second-level packet index or second-level sample plan;
- no explicit distinction between complete-flow coverage rows and sampled-fragment distortion rows;
- no primary `<= 15s` versus `> 15s` cohort reporting;
- no explicit fragmentation-rate summary for long baseline flows;
- no v3 summary table with mean and standard deviation of distortion factors;
- current size and sending-rate estimation semantics do not match the new sampled-flow formulas; and
- older helper families inside `metrics.py` still reflect the earlier reporting model and should not be reused as if they were v3-ready.

### Important subtlety

The current `flow_metrics.parquet` path partially preserves sampled-flow fragmentation because multiple sampled fragments can map back to the same baseline flow.
However, that is not yet a clean methodology contract for the new analysis because:

- the denominator unit is still a complete flow;
- the distortion unit is now a sampled fragment;
- the ratio definitions are changing; and
- the current single-table model makes completeness and fragmentation semantics too easy to mix together.

---

## Proposed v3 Architecture

### Conceptual flow

`raw captures -> staged captures -> canonical packets -> packet-second index -> baseline complete flows -> sampling plans -> sampled packets -> sampled flows -> fragment-to-complete-flow mapping -> cohort metrics -> scalar summary exports`

### Stage order

1. dataset discovery and config resolution
2. ingest and optional staging
3. packet extraction
4. packet-second indexing
5. complete-flow baseline construction
6. sampling-plan generation
7. sampled-packet fanout
8. sampled-flow reconstruction
9. fragment-to-complete-flow mapping
10. metric aggregation
11. scalar report export

### Why the new stages exist

- `packet-second indexing` exists because the new sampling rule is time-bucketed rather than global.
- `sampling-plan generation` isolates methodology from packet materialization and keeps the rule inspectable.
- `fragment-to-complete-flow mapping` is now an explicit stage because long-flow fragmentation is part of the reported result, not only an implementation detail.
- `metric aggregation` must now consume two granularities:
  complete-flow coverage and sampled-fragment distortion.

---

## Authoritative Tables And Outputs

`pipeline-v3` should stop trying to represent all meanings in one table.

The proposed authoritative tables are:

### 1. `packet_seconds.parquet`

Suggested path:

`results/<dataset_id>/tables/{dataset_id}_packet_seconds.parquet`

One row per second with:

- `dataset_id`
- `second_start_timestamp_us`
- `second_end_timestamp_us`
- `packet_count`
- `flow_eligible_packet_count`
- optional row-group or packet-index bounds for efficient rescans

Bucket rule:

- for the `x`-th second bucket, every packet with timestamp `t >= x` and `t < x + 1` falls into that bucket;
- in implementation terms, use one canonical second-id derivation from packet timestamps and keep it identical across packet indexing, sampling-plan generation, and sampled-packet fanout.

Purpose:

- make per-second sampling inspectable;
- allow fast sampling-plan computation without rescanning full flow data; and
- support deterministic resume and validation.

### 2. `complete_flow_coverage.parquet`

Suggested path:

`results/<dataset_id>/tables/{dataset_id}_complete_flow_coverage.parquet`

One row per complete flow per sampling rate with:

- `complete_flow_id`
- `sampling_rate`
- complete-flow packet, byte, and duration fields
- `duration_cohort` with values `short_le_15s` or `long_gt_15s`
- `detected_flag`
- `sampled_fragment_count`
- optional diagnostics such as first and last matched sampled timestamps

Purpose:

- keep the completeness denominator explicit; and
- provide the row-level source for downstream detection and fragmentation aggregation.

### 3. `sampled_fragment_metrics.parquet`

Suggested path:

`results/<dataset_id>/tables/{dataset_id}_sampled_fragment_metrics.parquet`

One row per sampled flow fragment matched to one complete flow with:

- `sampled_flow_id`
- `complete_flow_id`
- `sampling_rate`
- `duration_cohort`
- observed sampled fragment byte fields
- sampled fragment byte size fields, computed from the sampled flow-size rule in active methodology
- sampled-flow and complete-flow duration fields, reported in second-aligned seconds
- complete-flow byte fields
- fragment ordinal within the complete flow
- `flow_duration_underestimation_factor`
- `flow_byte_size_underestimation_factor`
- `flow_byte_size_overestimation_factor`
- `post_flow_byte_sending_rate_underestimation_factor`
- `post_flow_byte_sending_rate_overestimation_factor`
- `online_flow_byte_sending_rate_underestimation_factor`
- `online_flow_byte_sending_rate_overestimation_factor`

Purpose:

- preserve fragmentation as first-class output;
- keep distortion rows defined on the sampled-fragment unit; and
- avoid duplicating completeness denominators unnecessarily.

### 4. `coverage_summary.parquet`

Suggested path:

`results/<dataset_id>/tables/{dataset_id}_coverage_summary.parquet`

One row per sampling rate per duration cohort per aggregate metric with:

- `sampling_rate`
- `duration_cohort`
- `aggregate_name`
- `numerator`
- `denominator`
- `value`
- `complete_flow_count`
- `detected_complete_flow_count`
- `sampled_fragment_count`

Purpose:

- isolate short-flow detection rate and long-flow fragmentation rate from distortion-factor distribution summaries;
- give plotting and report layers one explicit source for completeness-style aggregates.

### 5. `ground_truth_overview.parquet`

Suggested path:

`results/<dataset_id>/tables/{dataset_id}_ground_truth_overview.parquet`

One row per ground-truth metric with:

- `metric_name`
- `mean`
- `stddev`
- `median`
- `p95`
- `defined_count`

Purpose:

- persist the dataset-level `1:1` baseline overview requested by `Flow analysis.md`; and
- keep report-writing access to absolute baseline duration, byte-size, online-rate, and post-rate summaries without re-scanning packet or flow tables.

### 6. `metric_summary.parquet`

Suggested path:

`results/<dataset_id>/tables/{dataset_id}_metric_summary.parquet`

One row per sampling rate per duration cohort per metric with:

- `sampling_rate`
- `duration_cohort`
- `metric_name`
- `mean`
- `stddev`
- `defined_count`

Purpose:

- give the report layer exactly the distortion-summary contract requested by the new methodology; and
- avoid forcing reports to recompute cohort summaries from raw fragment tables.

### 7. `flow_analysis_values.txt`

Suggested path:

`results/<dataset_id>/tables/{dataset_id}_flow_analysis_values.txt`

This is the primary user-facing output for the strict `Flow analysis.md` contract. It should read from:

- `ground_truth_overview.parquet`
- `complete_flow_coverage.parquet`
- `coverage_summary.parquet`
- `sampled_fragment_metrics.parquet`
- `metric_summary.parquet`

and record only scalar values:

- the active zero-duration exclusion policy;
- the ground-truth overview metrics for positive-duration complete flows;
- short-flow detection rate;
- long-flow fragmentation rate; and
- mean and standard deviation for each distortion factor in each cohort.

---

## Stage-By-Stage Redesign

## Module 1: Dataset Discovery And Config Resolution

Keep the `pipeline-v2` model:

- one dataset root;
- deterministic dataset discovery;
- explicit resolved config snapshot;
- no mutation of the shared template.

New required fields:

- `methodology.metric_version`
- `sampling.bucket_seconds`
- `sampling.quota_rounding`
- `sampling.selector`
- `runtime.rate_workers`
- `runtime.partition_workers`
- `runtime.rate_group_size`
- `runtime.chunk_target_rows`

---

## Module 2: Ingest And Optional Staging

Keep the current behaviour:

- immutable raw inputs;
- explicit staging actions;
- header-based capture detection when possible.

Safe parallelism remains:

- across independent files only.

---

## Module 3: Packet Extraction

Keep the current canonical packet table, but extend the stage so it can optionally emit the packet-second index in the same scan.

Key rule:

- do not add richer packet-scale outputs that duplicate the full packet table unless they are required for methodology.

Balanced optimisation:

- fuse second-bucket accounting into packet extraction so the program does not need a second full packet scan just to count packets per second.

---

## Module 4: Packet-Second Indexing

If second-bucket accounting is not fused into packet extraction, make it a dedicated bounded scan over the canonical packet table.

Rules:

- second buckets are derived from packet timestamps only;
- this stage does not apply flow semantics;
- the output must remain small enough to load entirely for rate planning.

Parallelism:

- not required by default;
- if later parallelised, do it across packet row groups with deterministic second-boundary merges.

---

## Module 5: Complete-Flow Baseline Construction

Keep the current hash-partitioned, external-sort style baseline builder as the reference path.

Important changes:

- rename the semantic role from generic baseline flows to complete flows in docs and v3 outputs;
- annotate every complete flow with its duration cohort:
  `short_le_15s` or `long_gt_15s`.

Balanced optimisation:

- keep the global baseline contract serial at the dataset level;
- optionally parallelise partition-local sort and reconstruction in bounded waves only after partition files are frozen.

Do not:

- rebuild the baseline independently per sampling rate;
- parallelise in a way that risks inconsistent timeout application.

---

## Module 6: Sampling-Plan Generation

This is new and should be explicit.

Inputs:

- `packets.parquet`
- sampling rates
- packet selector rule

Outputs:

- `results/<dataset_id>/tables/<dataset_id>_sampling_plan.parquet`

One row per sampling rate with:

- `sampling_rate`
- `counting_scope`
- `first_selected_packet_index`
- `selection_stride`
- `total_packet_count`
- `sampled_packet_count`

Purpose:

- freeze the methodology before packet fanout starts;
- make the sampling rule auditable;
- decouple small planning work from large packet materialization.

Parallelism:

- fully safe across rates because the input is a small summary table.

---

## Module 7: Sampled-Packet Fanout

This replaces the current global packet sampler.

### Required behaviour

For each second and each sampling rate:

- read the target sample count from the sampling plan;
- choose packets within that second according to the configured selector;
- write sampled packet parts for that rate.

Important rule:

- duration cohorts derived from the `1:1` baseline are analytical labels only and must not change the global per-second sampling denominator or packet-selection rule.

### Recommended implementation

Use a multi-rate fanout scan:

1. read one bounded canonical packet chunk;
2. split the chunk into complete one-second buckets plus one carry-over partial bucket;
3. apply the frozen sampling plan for a bounded group of rates;
4. flush per-rate sampled packet parts;
5. release the chunk before reading the next one.

### Why this is preferable

It avoids rescanning the full packet table once per rate while still keeping memory bounded.

### Safe parallelism

- parallelise across bounded groups of rates only after the sampling plan is frozen;
- do not let each worker read the entire packet table for every rate unless the user explicitly prioritises simplicity over I/O cost;
- keep group size memory-capped, for example `1` to `3` rates per fanout worker on a local machine.

---

## Module 8: Sampled-Flow Reconstruction

This remains conceptually similar to the current sampled-flow builder:

- sampled flows are reconstructed from sampled packets only;
- the same `15` second inactivity timeout applies;
- no missing packets are inferred from the baseline.

Recommended reuse:

- keep the existing hash-partitioned flow-construction helpers;
- run them per sampling rate on sampled packet parts.

Safe parallelism:

- across rates after the shared complete-flow baseline is frozen;
- optionally across partition waves within a rate, under a hard memory cap.

---

## Module 9: Fragment-To-Complete-Flow Mapping

This becomes a first-class module instead of an internal side effect of metric computation.

Inputs:

- complete flows
- sampled flows
- flow key definition
- complete-flow interval bounds

Outputs:

- `results/<dataset_id>/tables/{dataset_id}_flow_fragment_mapping.parquet`

Rules:

- every sampled fragment must map to exactly one complete flow;
- same key plus interval inclusion remains the matching rule;
- ambiguous matches are errors;
- unmatched sampled fragments are errors;
- every complete flow must remain visible even when no fragment maps to it.

This stage is the point where `sampled_fragment_count` per complete flow is frozen.

Parallelism:

- partition by complete-flow hash or by directional key hash;
- keep partition ownership deterministic;
- emit one mapping part per partition and assemble at the end.

---

## Module 10: Metric Aggregation

This stage should now build four contracts:

1. complete-flow coverage rows
2. coverage aggregate rows
3. sampled-fragment distortion rows
4. rate-and-cohort distortion summary rows

### Short-flow cohort metrics

For complete flows with duration `<= 15s`:

- detection rate = detected eligible complete flows / total eligible complete flows
- duration underestimation factor = sampled fragment duration / complete duration, using second-aligned timestamps
- byte size factors use `(observed sampled fragment byte count * sampling_rate) / complete byte count`
- exact byte-size factor `1.0` is excluded from both overestimation and underestimation buckets
- byte-size overestimation proportion = sampled flows with byte-size factor `> 1.0` / total sampled flows after zero-duration filtering
- byte-size underestimation proportion = sampled flows with byte-size factor `< 1.0` / total sampled flows after zero-duration filtering
- post flow byte sending-rate factors use `(sb / sd) / (cb / cd)` when `sd > 0`, with `sd` and `cd` derived from second-aligned timestamps
- exact post flow byte sending-rate factor `1.0` is excluded from both overestimation and underestimation buckets
- post flow byte sending-rate overestimation proportion = sampled flows with post-rate factor `> 1.0` / total sampled flows after zero-duration filtering
- post flow byte sending-rate underestimation proportion = sampled flows with post-rate factor `< 1.0` / total sampled flows after zero-duration filtering
- online flow byte sending-rate factors are computed per sampled flow by:
  1. enumerating present seconds under the shared inactivity timeout;
  2. computing per-second ratios `scaled_sampled_bytes_in_second / complete_online_flow_byte_sending_rate`;
  3. discarding seconds with `0/0` scaled-sampled-vs-complete bytes or exact per-second factor `1.0`;
  4. averaging the retained `< 1.0` factors into the sampled flow's underestimation factor; and
  5. averaging the retained `> 1.0` factors into the sampled flow's overestimation factor
- exact online flow byte sending-rate factor `1.0` is excluded from both overestimation and underestimation buckets
- online flow byte sending-rate overestimation proportion = sampled flows with online-rate factor `> 1.0` / total sampled flows after zero-duration filtering
- online flow byte sending-rate underestimation proportion = sampled flows with online-rate factor `< 1.0` / total sampled flows after zero-duration filtering

Validation invariant:

- for complete flows with duration `<= 15s`, `sampled_fragment_count <= 1` must always hold under the shared `15s` timeout.
- zero-duration complete flows are excluded from comparative analyses.
- zero-duration sampled flows are excluded from subsequent analyses.

### Long-flow cohort metrics

For complete flows with duration `> 15s`:

- fragmentation rate = sampled fragment count / total complete flows
- long detection rate = detected long mother complete flows / total long complete flows
- sflow fragmentation rate = sampled fragment count / detected complete flows
- the same byte-only factors are still computed per matched sampled fragment using the scaled sampled byte size estimates
- every fragment remains independent for distortion distributions

### Summary rule

For the `1:1` baseline:

- compute dataset-level ground-truth overview metrics in `ground_truth_overview.parquet`;
- exclude zero-duration complete flows from those summaries; and
- expose the same scalar values again in `flow_analysis_values.txt`.

For each sampling rate and duration cohort:

- compute mean and standard deviation for each distortion factor over defined fragment rows;
- compute short detection rate, long detection rate, long flow fragmentation rate, sflow fragmentation rate, and the six sampled-flow over/under proportion metrics in `coverage_summary.parquet`;
- keep `metric_summary.parquet` for distortion-factor summaries only.

### Important v3 difference

`pipeline-v3` now treats scaled sampled size estimates as part of the core methodology:

- sampled packet size estimate = observed sampled fragment packet count * sampling rate
- sampled byte size estimate = observed sampled fragment byte count * sampling rate

The authoritative fragment table should therefore keep both:

- observed sampled packet and byte counts; and
- scaled sampled packet and byte size estimates used in v3 distortion formulas.

---

## Module 11: Plot Query And Report Preparation

The v3 plot-query layer should pivot away from one mixed metric table and instead read the authoritative tables that match each question:

- ground-truth overview tables from `ground_truth_overview.parquet`
- completeness line plots from `coverage_summary.parquet`
- fragmentation line plots from `coverage_summary.parquet`
- distortion histograms from `sampled_fragment_metrics.parquet`
- thesis-ready summary tables from `metric_summary.parquet`

Recommended plot families:

- short-flow detection rate vs sampling rate
- long-flow fragmentation rate vs sampling rate
- byte-size factor distribution by cohort
- duration underestimation factor distribution by cohort
- post byte sending-rate factor distribution by cohort
- online byte sending-rate factor distribution by cohort

---

## Parallelism Model

### Default scheduling order

1. dataset registry
2. ingest
3. packet extraction plus packet-second indexing
4. complete-flow baseline construction
5. sampling-plan generation
6. rate-parallel sampled-packet fanout
7. rate-parallel sampled-flow reconstruction
8. rate-parallel fragment mapping
9. rate-parallel metric aggregation
10. scalar summary export

### Safe parallel units

- independent raw files during ingest;
- sampling rates after baseline and sampling plan are frozen;
- hash partitions within sampled-flow reconstruction and fragment mapping;
- plot generation after authoritative tables are frozen.

### Unsafe parallel units

- competing baseline builders for the same dataset;
- independent workers inventing different per-second sampling rules;
- metric workers using different duration-cohort logic or ratio definitions;
- large uncontrolled per-rate rescans of the same packet table without a memory and I/O cap.

### Scheduler rule

Worker counts should be stage-specific and budget-aware:

`effective_workers = min(requested_workers, cpu_cap, memory_cap, open_file_cap)`

Where:

- `cpu_cap` respects `runtime.polars_threads`;
- `memory_cap` is derived from measured or configured per-worker peak memory;
- `open_file_cap` prevents partition-wave fanout from exhausting local file descriptors.

### Stage observability

Each long-running pipeline stage should expose visible progress:

- ingest: dataset and file progress
- packet extraction: file progress plus bytes or packets processed
- packet-second indexing: packet or row-group progress
- complete-flow baseline construction: partitioning progress and reconstruction progress
- sampling-plan generation: per-rate and per-second planning progress
- sampled-packet fanout: per-rate-group and packet progress
- sampled-flow reconstruction: per-rate and per-partition progress
- fragment mapping: per-rate and per-partition progress
- metric aggregation: per-rate and per-partition progress
- scalar summary export: per-rate progress and file-write completion

If an exact total is unknown for a substep, the runtime should still show live processed-unit counts and elapsed time rather than leaving the stage silent.

---

## Conservative Memory Chunking

### Packet chunking

Use one bounded packet chunk at a time, for example by:

- target rows per chunk; or
- target uncompressed bytes per chunk.

The exact knob should be explicit in config.

### Second-bucket carry-over

Per-second sampling requires chunk boundaries to preserve second membership.
Therefore the fanout sampler must keep only:

- the incomplete trailing second from the current chunk; and
- the next chunk needed to complete it.

Do not retain more packet history than that during packet fanout.

### Streaming rule

Packet-scale artefacts must remain streaming-first:

- `packet_seconds.parquet`, `sampling_plan.parquet`, `coverage_summary.parquet`, and `metric_summary.parquet` are small enough to materialize fully;
- canonical packets, sampled packets, sampled flows, and fragment mappings should stay chunked or partitioned;
- cohort labels are flow-level analytical labels and must not become a packet-level split that duplicates packet tables or packet scans.

### Time representation

Use integer microsecond time as the canonical packet-scale representation:

- `timestamp_us` is the authoritative packet-scale time field;
- second-bucket assignment should be derived from that integer representation;
- human-readable datetime columns should be derived only where needed in smaller downstream tables or reports.

### Flow partitioning

For complete and sampled flow reconstruction:

- continue to partition by directional flow-key hash;
- flush partition buffers early under low-memory profiles;
- process partitions in waves instead of all at once.

### Metric partitioning

For mapping and summary building:

- partition by `complete_flow_id` hash;
- keep one partition pair in memory at a time;
- assemble output parquet from partition parts rather than one monolithic concat.

### Output assembly

Continue the current streamed Parquet assembly approach:

- write part files;
- copy row groups into final outputs;
- avoid full-frame concat for packet- or flow-scale tables.

### Cache policy

Treat intermediate sampled artefacts as cache-policy controlled rather than automatically authoritative:

- non-`1:x` `sampled_packets` and `sampled_flows` may be persisted for resume, validation, or debugging;
- `1:1` should reuse canonical packets and baseline flows rather than writing redundant sampled parquet duplicates; and
- the authoritative long-lived outputs for analysis should remain `ground_truth_overview.parquet`, `complete_flow_coverage.parquet`, `coverage_summary.parquet`, `sampled_fragment_metrics.parquet`, and `metric_summary.parquet`.

---

## Balanced Speedup Optimisations

The preferred speedups are the ones that lower repeated I/O or repeated full-table work without weakening semantics.

### High-value optimisations

1. Fuse packet extraction and packet-second indexing in one scan.
2. Build the sampling plan from the small second-index table instead of the full packet table.
3. Use multi-rate packet fanout so the canonical packet table is scanned once per rate group rather than once per rate.
4. Reuse the existing bounded flow-construction helpers for sampled-flow reconstruction instead of inventing a second flow engine.
5. Materialize mapping and metric partitions directly to Parquet parts, then stream-assemble final outputs.
6. Limit Polars threads per worker and prefer coarse-grained rate or partition parallelism over uncontrolled nested threading.

### Parallelism recommendation

Prefer one heavy parallel axis at a time:

- first parallelize across sampling-rate groups;
- only add partition-parallel work inside one rate after measuring that one rate still dominates wall time;
- avoid enabling rate-parallel and partition-parallel heavy work together by default on the local machine target.

### Conservative local starting profile

For the target local machine, the recommended starting runtime profile is:

- `workers: 2`
- `rate_workers: 2`
- `partition_workers: 1`
- `rate_group_size: 2`
- `chunk_target_rows: 250000`
- `polars_threads: 1`

Increase partition-level concurrency only after measuring one representative dataset run and confirming that memory headroom remains stable.

### GPU stance

`pipeline-v3` may integrate GPU acceleration for low-risk downstream tasks, but the CPU reference path remains authoritative.

Pragmatic GPU rule:

- use GPU only when the task is already tabular;
- use GPU only when the task is rerun often enough that post-validation speedup matters;
- use GPU only when CPU/GPU parity can be checked cleanly on the same saved inputs.

Risk profile:

- low risk for downstream grouped aggregations and plot-query pre-aggregation over already-tabular saved outputs;
- medium risk for large downstream joins or reductions in fragment-mapping or metric-summary work, where transfer cost and library behaviour must still be validated;
- high risk for ordered, stateful upstream stages where GPU adoption could easily change semantics or erase the CPU reference path.

Good GPU candidates, only after the CPU path is validated:

- already-tabular grouped aggregations over saved flow-level or summary-level parquet tables;
- downstream aggregation work that builds `coverage_summary.parquet` or `metric_summary.parquet` from already-saved authoritative tables;
- plot-query pre-aggregation over smaller downstream tables.

Poor GPU candidates for the first GPU rollout:

- packet parsing;
- global packet fanout with deterministic first-of-`N` selection;
- flow reconstruction with timeout-sensitive ordered state;
- any stage whose correctness depends on exact ordered streaming semantics.

GPU rollout rules:

- GPU is allowed only for low-risk downstream tasks in the first rollout;
- every GPU-enabled task must keep a CPU fallback path;
- CPU and GPU outputs must be compared on the same saved inputs before GPU is enabled by default for that task;
- if GPU memory is insufficient or validation fails, the stage must fall back to CPU rather than failing the whole run.

The default `pipeline-v3` execution target remains CPU-first, with targeted GPU pilots only for clearly isolated downstream tabular stages that do not change semantics.

### Optimisations to avoid by default

1. Holding all sampled rates in memory simultaneously.
2. Building separate full packet tables per rate.
3. Recomputing the complete-flow baseline per rate.
4. Collecting raw distortion values into Python lists for summary statistics.
5. Aggressive parallelism inside every stage without stage-specific memory accounting.

---

## Proposed Config Extensions

Suggested additions to `run_conf.yaml`:

```yaml
methodology:
  metric_version: v3_fragmentation
  flow_key_fields: [src_ip, dst_ip, src_port, dst_port, protocol]
  inactivity_timeout_seconds: 15
  duration_cohort_split_seconds: 15
  size_basis: both
  byte_basis: wire_len

sampling:
  rates: [5, 10, 100, 200, 500, 1000]
  method: global_systematic
  bucket_seconds: 1
  quota_rounding: not_applicable
  selector: first_packet_in_block

runtime:
  workers: 2
  rate_workers: 2
  partition_workers: 1
  rate_group_size: 2
  chunk_target_rows: 250000
  memory_budget_mb: 20480
  polars_threads: 1
  progress_bars: true
  gpu_mode: low_risk_only
  gpu_targets: [coverage_summary, metric_summary]
  gpu_fallback_cpu: true
```

Notes:

- `workers` remains the overall runtime ceiling;
- `rate_workers` and `partition_workers` make the parallelism contract explicit instead of hiding it under one generic integer;
- `metric_version` prevents silent mixing of v2 and v3 outputs;
- GPU settings in the first rollout apply only to downstream low-risk tasks and must not change methodology or stage outputs.

---

## Migration Plan

Implement `pipeline-v3` in validated slices.

### Slice 1: Freeze the methodology contract

- decide dataset-wide counting scope;
- decide deterministic block selector;
- add `metric_version` to config and manifests;
- document v2 versus v3 ratio direction explicitly.

### Slice 2: Add packet-second indexing and sampling-plan outputs

- extend packet extraction or add the dedicated stage;
- validate second counts on a small fixture;
- ensure plan generation is deterministic.

### Slice 3: Replace the sampler

- implement global first-of-`N` fanout;
- keep the current v2 sampler available behind `metric_version = v2`;
- validate sampled packet counts against canonical packet indices.

### Slice 4: Add fragment mapping and v3 metric tables

- emit `complete_flow_coverage.parquet`;
- emit `sampled_fragment_metrics.parquet`;
- emit `metric_summary.parquet`;
- validate short-flow detection rate and long-flow fragmentation rate separately.

### Slice 5: Rewrite report outputs

- add the scalar text summary output;
- keep report exports tied to the new authoritative tables; and
- retire or clearly mark legacy distribution-oriented plot assumptions from the default run path.

### Slice 6: Pilot GPU on low-risk downstream tasks

- keep the CPU path as the reference implementation;
- pilot GPU only for `coverage_summary` and `metric_summary` style downstream tabular work;
- compare CPU and GPU outputs on the same saved inputs before enabling GPU by default for any one task;
- require automatic CPU fallback when GPU execution is unavailable or fails validation.

### Slice 7: Add bounded parallel scheduler improvements

- add rate-worker and partition-wave scheduling;
- measure peak RSS and throughput;
- keep the serial reference path intact.

---

## Validation Requirements

`pipeline-v3` should not be accepted without focused fixtures that cover:

1. a short complete flow detected as one sampled fragment;
2. a short complete flow missed entirely;
3. a long complete flow fragmented into multiple sampled fragments;
4. a long complete flow with only one sampled fragment;
5. zero-duration sampled fragments;
6. deterministic per-second sample quotas under repeated runs;
7. consistent mapping of every sampled fragment to exactly one complete flow; and
8. stable outputs under the configured memory budget.
9. CPU and GPU downstream outputs match for every GPU-enabled low-risk task before GPU becomes a default path.

The validation gate for each slice should report:

- what semantic contract changed;
- what outputs were added or replaced;
- what fixture was used;
- what passed;
- what remains unresolved.

---

## Recommended Next Step

The first implementation slice should be:

1. lock down the per-second sampling semantics in config and docs;
2. add `packet_seconds.parquet` plus `sampling_plan.parquet`; and
3. keep the rest of the current pipeline unchanged until those two artefacts are validated.

That gives the repository a stable v3 sampling contract before flow fragmentation and summary logic are rewritten.
