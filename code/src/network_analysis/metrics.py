"""Metric computation aligned to ``docs/hot/Flow analysis.md``."""

from __future__ import annotations

from math import sqrt
from typing import Any, Iterable
from pathlib import Path
import shutil

import polars as pl

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .constants import PREFERRED_TABULAR_FORMAT
from .flow_construction import _resolve_byte_field
from .logging import emit_runtime_event, progress_bar
from .parquet_streaming import stream_copy_parquet_parts
from .types import ArtifactContract, ModuleName

FLOW_DETECTION_RATE_AGGREGATE = "flow_detection_rate"
FLOW_FRAGMENTATION_RATE_AGGREGATE = "flow_fragmentation_rate"
SFLOW_FRAGMENTATION_RATE_AGGREGATE = "sflow_fragmentation_rate"
LONG_FLOW_DETECTION_RATE_AGGREGATE = "long_flow_detection_rate"
FLOW_BYTE_SIZE_OVERESTIMATION_PROPORTION_AGGREGATE = "flow_byte_size_overestimation_proportion"
FLOW_BYTE_SIZE_UNDERESTIMATION_PROPORTION_AGGREGATE = "flow_byte_size_underestimation_proportion"
POST_FLOW_BYTE_SENDING_RATE_OVERESTIMATION_PROPORTION_AGGREGATE = (
    "post_flow_byte_sending_rate_overestimation_proportion"
)
POST_FLOW_BYTE_SENDING_RATE_UNDERESTIMATION_PROPORTION_AGGREGATE = (
    "post_flow_byte_sending_rate_underestimation_proportion"
)
ONLINE_FLOW_BYTE_SENDING_RATE_OVERESTIMATION_PROPORTION_AGGREGATE = (
    "online_flow_byte_sending_rate_overestimation_proportion"
)
ONLINE_FLOW_BYTE_SENDING_RATE_UNDERESTIMATION_PROPORTION_AGGREGATE = (
    "online_flow_byte_sending_rate_underestimation_proportion"
)
ONLINE_RATE_SECONDS_EXTENSION = 15
BYTES_BY_SECOND_PARTITION_COUNT = 256
SUMMARY_AGGREGATION_BATCH_SIZE = 250_000
GROUND_TRUTH_FLOW_DURATION_METRIC = "flow_duration"
GROUND_TRUTH_FLOW_BYTE_SIZE_METRIC = "flow_byte_size"
GROUND_TRUTH_ONLINE_FLOW_BYTE_SENDING_RATE_METRIC = "online_flow_byte_sending_rate"
GROUND_TRUTH_POST_FLOW_BYTE_SENDING_RATE_METRIC = "post_flow_byte_sending_rate"
BASELINE_IDENTITY_SOURCE_KIND = "baseline_identity"
RATE_ONE_SAMPLING_RATE = 1
METRIC_SUMMARY_COLUMNS = (
    "flow_duration_underestimation_factor",
    "flow_byte_size_underestimation_factor",
    "flow_byte_size_overestimation_factor",
    "post_flow_byte_sending_rate_underestimation_factor",
    "post_flow_byte_sending_rate_overestimation_factor",
    "online_flow_byte_sending_rate_underestimation_factor",
    "online_flow_byte_sending_rate_overestimation_factor",
)
PROPORTION_AGGREGATE_NAMES = (
    FLOW_BYTE_SIZE_OVERESTIMATION_PROPORTION_AGGREGATE,
    FLOW_BYTE_SIZE_UNDERESTIMATION_PROPORTION_AGGREGATE,
    POST_FLOW_BYTE_SENDING_RATE_OVERESTIMATION_PROPORTION_AGGREGATE,
    POST_FLOW_BYTE_SENDING_RATE_UNDERESTIMATION_PROPORTION_AGGREGATE,
    ONLINE_FLOW_BYTE_SENDING_RATE_OVERESTIMATION_PROPORTION_AGGREGATE,
    ONLINE_FLOW_BYTE_SENDING_RATE_UNDERESTIMATION_PROPORTION_AGGREGATE,
)

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.METRICS,
    description="Build v3 coverage, fragmentation, and distortion summaries from mapped sampled fragments.",
    inputs=(
        "baseline flows",
        "sampling manifest",
        "flow fragment mapping",
        "duration cohort split",
    ),
    outputs=(
        ArtifactContract(
            name="ground_truth_overview",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_ground_truth_overview.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Ground-truth-only scalar overview metrics derived from positive-duration complete flows.",
        ),
        ArtifactContract(
            name="complete_flow_coverage",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_complete_flow_coverage.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="One row per complete flow per sampling rate with detection and fragment-count coverage fields.",
        ),
        ArtifactContract(
            name="coverage_summary",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_coverage_summary.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Per-rate per-cohort detection and fragmentation aggregates.",
        ),
        ArtifactContract(
            name="sampled_fragment_metrics",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_sampled_fragment_metrics.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Per-fragment distortion metrics after mapping sampled fragments to complete flows.",
        ),
        ArtifactContract(
            name="metric_summary",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_metric_summary.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Per-rate per-cohort distortion-factor mean and standard deviation summaries.",
        ),
        ArtifactContract(
            name="flow_analysis_values",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_flow_analysis_values.txt",
            format="txt",
            description="Scalar flow-analysis values recorded in plain text.",
        ),
    ),
    implemented=True,
)

GROUND_TRUTH_OVERVIEW_SCHEMA = {
    "dataset_id": pl.Utf8,
    "metric_name": pl.Utf8,
    "mean": pl.Float64,
    "stddev": pl.Float64,
    "median": pl.Float64,
    "p95": pl.Float64,
    "defined_count": pl.Int64,
}

COMPLETE_FLOW_COVERAGE_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "complete_flow_id": pl.Utf8,
    "protocol": pl.Utf8,
    "complete_packet_count": pl.Int64,
    "complete_byte_count": pl.Int64,
    "complete_duration_seconds": pl.Float64,
    "duration_cohort": pl.Utf8,
    "detected_flag": pl.Boolean,
    "sampled_fragment_count": pl.Int64,
    "first_sampled_start_timestamp_us": pl.Int64,
    "last_sampled_end_timestamp_us": pl.Int64,
}

COVERAGE_SUMMARY_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "duration_cohort": pl.Utf8,
    "aggregate_name": pl.Utf8,
    "numerator": pl.Int64,
    "denominator": pl.Int64,
    "value": pl.Float64,
    "complete_flow_count": pl.Int64,
    "detected_complete_flow_count": pl.Int64,
    "sampled_fragment_count": pl.Int64,
}

SAMPLED_FRAGMENT_METRICS_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "duration_cohort": pl.Utf8,
    "sampled_flow_id": pl.Utf8,
    "complete_flow_id": pl.Utf8,
    "sampled_fragment_ordinal": pl.Int64,
    "protocol": pl.Utf8,
    "observed_sampled_byte_count": pl.Int64,
    "sampled_byte_size": pl.Int64,
    "sampled_duration_seconds": pl.Float64,
    "sampled_byte_sending_rate": pl.Float64,
    "complete_byte_size": pl.Int64,
    "complete_duration_seconds": pl.Float64,
    "complete_byte_sending_rate": pl.Float64,
    "flow_duration_underestimation_factor": pl.Float64,
    "flow_byte_size_factor": pl.Float64,
    "flow_byte_size_underestimation_factor": pl.Float64,
    "flow_byte_size_overestimation_factor": pl.Float64,
    "post_flow_byte_sending_rate_factor": pl.Float64,
    "post_flow_byte_sending_rate_underestimation_factor": pl.Float64,
    "post_flow_byte_sending_rate_overestimation_factor": pl.Float64,
    "online_flow_byte_sending_rate_underestimation_factor": pl.Float64,
    "online_flow_byte_sending_rate_overestimation_factor": pl.Float64,
}

METRIC_SUMMARY_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "duration_cohort": pl.Utf8,
    "metric_name": pl.Utf8,
    "mean": pl.Float64,
    "stddev": pl.Float64,
    "defined_count": pl.Int64,
}


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def run_module(config: PipelineConfig) -> tuple[Path, Path, Path, Path, Path, Path]:
    """Build coverage and distortion outputs from baseline flows and mapped fragments."""

    artifact_paths = build_artifact_paths(config)
    if not artifact_paths.baseline_flows.exists():
        raise FileNotFoundError(
            f"Baseline flow table is missing. Run {ModuleName.FLOW_CONSTRUCTION} first: {artifact_paths.baseline_flows}"
        )
    if not artifact_paths.sampling_manifest.exists():
        raise FileNotFoundError(
            f"Sampling manifest is missing. Run {ModuleName.SAMPLING} first: {artifact_paths.sampling_manifest}"
        )
    if not artifact_paths.flow_fragment_mapping.exists():
        raise FileNotFoundError(
            f"Flow fragment mapping is missing. Run {ModuleName.FRAGMENT_MAPPING} first: {artifact_paths.flow_fragment_mapping}"
        )

    sampling_manifest = pl.read_parquet(artifact_paths.sampling_manifest).sort("sampling_rate")
    if sampling_manifest.is_empty():
        raise ValueError("Metrics found no sampling runs.")

    artifact_paths.results_tables_dir.mkdir(parents=True, exist_ok=True)
    _build_ground_truth_overview(
        config=config,
        dataset_id=config.dataset.dataset_id,
        packets_path=artifact_paths.packets,
        baseline_flows_path=artifact_paths.baseline_flows,
        output_path=artifact_paths.ground_truth_overview,
    )
    if _parquet_output_has_columns(artifact_paths.complete_flow_coverage, COMPLETE_FLOW_COVERAGE_SCHEMA):
        emit_runtime_event(
            f"[dataset {config.dataset.dataset_id}] reusing existing complete flow coverage table"
        )
    else:
        coverage_parts_dir = artifact_paths.tmp_dir / "coverage_parts"
        shutil.rmtree(coverage_parts_dir, ignore_errors=True)
        coverage_parts_dir.mkdir(parents=True, exist_ok=True)

        try:
            coverage_part_paths = _materialize_complete_flow_coverage_parts(
                baseline_flows_path=artifact_paths.baseline_flows,
                flow_fragment_mapping_path=artifact_paths.flow_fragment_mapping,
                sampling_manifest=sampling_manifest,
                coverage_parts_dir=coverage_parts_dir,
                config=config,
            )

            stream_copy_parquet_parts(
                input_paths=tuple(coverage_part_paths),
                output_path=artifact_paths.complete_flow_coverage,
                empty_frame_factory=_empty_complete_flow_coverage_frame,
            )
        finally:
            shutil.rmtree(coverage_parts_dir, ignore_errors=True)

    _validate_short_flow_fragment_invariant(
        complete_flow_coverage_path=artifact_paths.complete_flow_coverage,
        duration_split_seconds=config.methodology.duration_cohort_split_seconds,
    )
    if _parquet_output_has_columns(artifact_paths.sampled_fragment_metrics, SAMPLED_FRAGMENT_METRICS_SCHEMA):
        emit_runtime_event(
            f"[dataset {config.dataset.dataset_id}] reusing existing sampled fragment metrics table"
        )
    else:
        _build_sampled_fragment_metrics(
            config=config,
            dataset_id=config.dataset.dataset_id,
            packets_path=artifact_paths.packets,
            baseline_flows_path=artifact_paths.baseline_flows,
            sampling_manifest_path=artifact_paths.sampling_manifest,
            flow_fragment_mapping_path=artifact_paths.flow_fragment_mapping,
            duration_split_seconds=config.methodology.duration_cohort_split_seconds,
            output_path=artifact_paths.sampled_fragment_metrics,
        )
    _build_coverage_summary(
        config=config,
        dataset_id=config.dataset.dataset_id,
        complete_flow_coverage_path=artifact_paths.complete_flow_coverage,
        sampled_fragment_metrics_path=artifact_paths.sampled_fragment_metrics,
        output_path=artifact_paths.coverage_summary,
    )
    _build_metric_summary(
        config=config,
        dataset_id=config.dataset.dataset_id,
        complete_flow_coverage_path=artifact_paths.complete_flow_coverage,
        sampled_fragment_metrics_path=artifact_paths.sampled_fragment_metrics,
        output_path=artifact_paths.metric_summary,
    )
    _write_flow_analysis_values_txt(
        config=config,
        ground_truth_overview_path=artifact_paths.ground_truth_overview,
        coverage_summary_path=artifact_paths.coverage_summary,
        metric_summary_path=artifact_paths.metric_summary,
        output_path=artifact_paths.flow_analysis_values_txt,
    )
    return (
        artifact_paths.ground_truth_overview,
        artifact_paths.complete_flow_coverage,
        artifact_paths.coverage_summary,
        artifact_paths.sampled_fragment_metrics,
        artifact_paths.metric_summary,
        artifact_paths.flow_analysis_values_txt,
    )


def _materialize_complete_flow_coverage_parts(
    *,
    baseline_flows_path: Path,
    flow_fragment_mapping_path: Path,
    sampling_manifest: pl.DataFrame,
    coverage_parts_dir: Path,
    config: PipelineConfig,
) -> list[Path]:
    baseline_partition_paths = _partition_baseline_coverage_rows(
        baseline_flows_path=baseline_flows_path,
        partition_dir=coverage_parts_dir / "baseline_partitions",
        config=config,
    )
    coverage_part_paths: list[Path] = []
    with progress_bar(
        total=sampling_manifest.height,
        desc=f"{config.dataset.dataset_id}: coverage",
        unit="rate",
        leave=False,
    ) as bar:
        for sampling_run in sampling_manifest.iter_rows(named=True):
            sampling_rate = int(sampling_run["sampling_rate"])
            emit_runtime_event(f"[dataset {config.dataset.dataset_id}] coverage 1:{sampling_rate} starting")
            sampled_flows_source_kind = str(sampling_run.get("sampled_flows_source_kind") or "sampled_flows")
            fragment_partition_paths: dict[int, Path] = {}
            if sampled_flows_source_kind != BASELINE_IDENTITY_SOURCE_KIND:
                fragment_partition_paths = _partition_fragment_counts_for_coverage(
                    flow_fragment_mapping_path=flow_fragment_mapping_path,
                    partition_dir=coverage_parts_dir / f"{sampling_rate:06d}x_fragment_partitions",
                    sampling_rate=sampling_rate,
                    config=config,
                )
            coverage_part_paths.extend(
                _write_rate_coverage_partitions(
                    baseline_partition_paths=baseline_partition_paths,
                    fragment_partition_paths=fragment_partition_paths,
                    output_dir=coverage_parts_dir / f"{sampling_rate:06d}x_coverage_partitions",
                    sampling_rate=sampling_rate,
                    baseline_identity=sampled_flows_source_kind == BASELINE_IDENTITY_SOURCE_KIND,
                    config=config,
                )
            )
            bar.update(1)
    return coverage_part_paths


def _partition_baseline_coverage_rows(
    *,
    baseline_flows_path: Path,
    partition_dir: Path,
    config: PipelineConfig,
) -> dict[int, Path]:
    emit_runtime_event(f"[dataset {config.dataset.dataset_id}] coverage baseline partitioning starting")
    pq = _load_pyarrow_parquet()
    parquet_file = pq.ParquetFile(baseline_flows_path)
    partition_dir.mkdir(parents=True, exist_ok=True)
    partition_paths: dict[int, Path] = {}
    writers: dict[int, Any] = {}
    chunk_size = max(config.runtime.chunk_target_rows, 1)
    source_columns = (
        "dataset_id",
        "flow_id",
        "protocol",
        "packet_count",
        "byte_count",
        "start_timestamp_us",
        "end_timestamp_us",
    )
    try:
        with progress_bar(
            total=max(int(parquet_file.metadata.num_rows), 1),
            desc=f"{config.dataset.dataset_id}: coverage baseline partitioning",
            unit="flow",
            leave=False,
        ) as bar:
            for record_batch in parquet_file.iter_batches(
                batch_size=chunk_size,
                columns=list(source_columns),
            ):
                if record_batch.num_rows == 0:
                    continue
                frame = (
                    pl.from_arrow(record_batch)
                    .select(
                        pl.col("dataset_id").cast(pl.Utf8),
                        pl.col("flow_id").cast(pl.Utf8).alias("complete_flow_id"),
                        pl.col("protocol").cast(pl.Utf8),
                        pl.col("packet_count").cast(pl.Int64).alias("complete_packet_count"),
                        pl.col("byte_count").cast(pl.Int64).alias("complete_byte_count"),
                        pl.col("start_timestamp_us").cast(pl.Int64),
                        pl.col("end_timestamp_us").cast(pl.Int64),
                    )
                    .with_columns(
                        _second_aligned_duration_seconds_expr(
                            start_column="start_timestamp_us",
                            end_column="end_timestamp_us",
                        ).alias("complete_duration_seconds")
                    )
                    .with_columns(
                        _duration_cohort_expr(
                            duration_column="complete_duration_seconds",
                            split_seconds=config.methodology.duration_cohort_split_seconds,
                        )
                    )
                    .with_columns(
                        _column_partition_expr(
                            partition_columns=("complete_flow_id",),
                            partition_count=BYTES_BY_SECOND_PARTITION_COUNT,
                        ).alias("_partition_id")
                    )
                )
                _write_partitioned_frame_chunks(
                    frame=frame,
                    partition_dir=partition_dir,
                    partition_paths=partition_paths,
                    writers=writers,
                    parquet_module=pq,
                )
                bar.update(record_batch.num_rows)
    finally:
        for writer in writers.values():
            writer.close()
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] coverage baseline partitioning completed "
        f"with {len(partition_paths)} active partitions"
    )
    return dict(sorted(partition_paths.items()))


def _partition_fragment_counts_for_coverage(
    *,
    flow_fragment_mapping_path: Path,
    partition_dir: Path,
    sampling_rate: int,
    config: PipelineConfig,
) -> dict[int, Path]:
    pq = _load_pyarrow_parquet()
    parquet_file = pq.ParquetFile(flow_fragment_mapping_path)
    partition_dir.mkdir(parents=True, exist_ok=True)
    partition_paths: dict[int, Path] = {}
    writers: dict[int, Any] = {}
    chunk_size = max(config.runtime.chunk_target_rows, 1)
    source_columns = (
        "sampling_rate",
        "complete_flow_id",
        "sampled_start_timestamp_us",
        "sampled_end_timestamp_us",
    )
    try:
        with progress_bar(
            total=max(int(parquet_file.metadata.num_rows), 1),
            desc=f"{config.dataset.dataset_id}: {sampling_rate}x coverage fragment partitioning",
            unit="fragment",
            leave=False,
        ) as bar:
            for record_batch in parquet_file.iter_batches(
                batch_size=chunk_size,
                columns=list(source_columns),
            ):
                if record_batch.num_rows == 0:
                    continue
                frame = (
                    pl.from_arrow(record_batch)
                    .with_columns(
                        _second_aligned_duration_seconds_expr(
                            start_column="sampled_start_timestamp_us",
                            end_column="sampled_end_timestamp_us",
                        ).alias("aligned_sampled_duration_seconds")
                    )
                    .filter(
                        (pl.col("sampling_rate") == sampling_rate)
                        & (pl.col("aligned_sampled_duration_seconds").cast(pl.Float64) > 0)
                    )
                    .select(
                        pl.col("complete_flow_id").cast(pl.Utf8),
                        pl.col("sampled_start_timestamp_us").cast(pl.Int64),
                        pl.col("sampled_end_timestamp_us").cast(pl.Int64),
                    )
                )
                if not frame.is_empty():
                    frame = frame.with_columns(
                        _column_partition_expr(
                            partition_columns=("complete_flow_id",),
                            partition_count=BYTES_BY_SECOND_PARTITION_COUNT,
                        ).alias("_partition_id")
                    )
                    _write_partitioned_frame_chunks(
                        frame=frame,
                        partition_dir=partition_dir,
                        partition_paths=partition_paths,
                        writers=writers,
                        parquet_module=pq,
                    )
                bar.update(record_batch.num_rows)
    finally:
        for writer in writers.values():
            writer.close()
    return dict(sorted(partition_paths.items()))


def _write_rate_coverage_partitions(
    *,
    baseline_partition_paths: dict[int, Path],
    fragment_partition_paths: dict[int, Path],
    output_dir: Path,
    sampling_rate: int,
    baseline_identity: bool,
    config: PipelineConfig,
) -> list[Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    part_paths: list[Path] = []
    with progress_bar(
        total=max(len(baseline_partition_paths), 1),
        desc=f"{config.dataset.dataset_id}: {sampling_rate}x coverage partitions",
        unit="partition",
        leave=False,
    ) as bar:
        for partition_id, baseline_partition_path in baseline_partition_paths.items():
            baseline = pl.read_parquet(baseline_partition_path)
            if baseline_identity:
                coverage = baseline.with_columns(
                    pl.lit(sampling_rate).cast(pl.Int64).alias("sampling_rate"),
                    pl.lit(True).alias("detected_flag"),
                    pl.lit(1).cast(pl.Int64).alias("sampled_fragment_count"),
                    pl.col("start_timestamp_us").cast(pl.Int64).alias("first_sampled_start_timestamp_us"),
                    pl.col("end_timestamp_us").cast(pl.Int64).alias("last_sampled_end_timestamp_us"),
                )
            else:
                fragment_counts = _coverage_fragment_counts_for_partition(
                    fragment_partition_paths.get(partition_id)
                )
                coverage = (
                    baseline.with_columns(pl.lit(sampling_rate).cast(pl.Int64).alias("sampling_rate"))
                    .join(fragment_counts, on="complete_flow_id", how="left")
                    .with_columns(
                        pl.col("sampled_fragment_count").fill_null(0).cast(pl.Int64),
                        pl.col("sampled_fragment_count").fill_null(0).cast(pl.Int64).gt(0).alias("detected_flag"),
                    )
                )
            coverage = coverage.select(*COMPLETE_FLOW_COVERAGE_SCHEMA)
            part_path = output_dir / f"{sampling_rate:06d}x_partition_{partition_id:04d}_complete_flow_coverage.parquet"
            coverage.write_parquet(part_path)
            part_paths.append(part_path)
            bar.update(1)
    return part_paths


def _coverage_fragment_counts_for_partition(fragment_partition_path: Path | None) -> pl.DataFrame:
    if fragment_partition_path is None or not fragment_partition_path.exists():
        return pl.DataFrame(
            {
                "complete_flow_id": pl.Series([], dtype=pl.Utf8),
                "sampled_fragment_count": pl.Series([], dtype=pl.Int64),
                "first_sampled_start_timestamp_us": pl.Series([], dtype=pl.Int64),
                "last_sampled_end_timestamp_us": pl.Series([], dtype=pl.Int64),
            }
        )
    return (
        pl.read_parquet(fragment_partition_path)
        .group_by("complete_flow_id")
        .agg(
            pl.len().cast(pl.Int64).alias("sampled_fragment_count"),
            pl.col("sampled_start_timestamp_us").min().cast(pl.Int64).alias("first_sampled_start_timestamp_us"),
            pl.col("sampled_end_timestamp_us").max().cast(pl.Int64).alias("last_sampled_end_timestamp_us"),
        )
    )


def _build_ground_truth_overview(
    *,
    config: PipelineConfig,
    dataset_id: str,
    packets_path: Path,
    baseline_flows_path: Path,
    output_path: Path,
) -> None:
    """Build the dataset-level ground-truth overview from positive-duration complete flows."""

    baseline = (
        pl.read_parquet(baseline_flows_path)
        .select(
            *config.methodology.flow_key_fields,
            pl.col("flow_id").alias("complete_flow_id"),
            pl.col("start_timestamp_us").cast(pl.Int64),
            pl.col("end_timestamp_us").cast(pl.Int64),
            pl.col("byte_count").cast(pl.Int64).alias("complete_byte_size"),
        )
        .with_columns(
            _second_aligned_duration_seconds_expr(
                start_column="start_timestamp_us",
                end_column="end_timestamp_us",
            ).alias("complete_duration_seconds")
        )
        .filter(pl.col("complete_duration_seconds") > 0)
    )
    if baseline.is_empty():
        output_path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(schema=GROUND_TRUTH_OVERVIEW_SCHEMA).write_parquet(output_path)
        return

    baseline_with_post_rate = baseline.with_columns(
        (
            pl.col("complete_byte_size").cast(pl.Float64)
            / pl.col("complete_duration_seconds").cast(pl.Float64)
        )
        .cast(pl.Float64)
        .alias(GROUND_TRUTH_POST_FLOW_BYTE_SENDING_RATE_METRIC)
    )
    online_flow_rates = baseline.select(
        "complete_flow_id",
        (
            pl.col("complete_byte_size").cast(pl.Float64)
            / _presence_second_count_expr(
                start_column="start_timestamp_us",
                end_column="end_timestamp_us",
            ).cast(pl.Float64)
        )
        .cast(pl.Float64)
        .alias(GROUND_TRUTH_ONLINE_FLOW_BYTE_SENDING_RATE_METRIC),
    )
    summary = pl.concat(
        (
            _summarize_ground_truth_metric(
                dataset_id=dataset_id,
                metric_name=GROUND_TRUTH_FLOW_DURATION_METRIC,
                frame=baseline_with_post_rate,
                value_column="complete_duration_seconds",
            ),
            _summarize_ground_truth_metric(
                dataset_id=dataset_id,
                metric_name=GROUND_TRUTH_FLOW_BYTE_SIZE_METRIC,
                frame=baseline_with_post_rate.with_columns(pl.col("complete_byte_size").cast(pl.Float64)),
                value_column="complete_byte_size",
            ),
            _summarize_ground_truth_metric(
                dataset_id=dataset_id,
                metric_name=GROUND_TRUTH_ONLINE_FLOW_BYTE_SENDING_RATE_METRIC,
                frame=online_flow_rates,
                value_column=GROUND_TRUTH_ONLINE_FLOW_BYTE_SENDING_RATE_METRIC,
            ),
            _summarize_ground_truth_metric(
                dataset_id=dataset_id,
                metric_name=GROUND_TRUTH_POST_FLOW_BYTE_SENDING_RATE_METRIC,
                frame=baseline_with_post_rate,
                value_column=GROUND_TRUTH_POST_FLOW_BYTE_SENDING_RATE_METRIC,
            ),
        ),
        how="vertical",
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    summary.write_parquet(output_path)


def _summarize_ground_truth_metric(
    *,
    dataset_id: str,
    metric_name: str,
    frame: pl.DataFrame,
    value_column: str,
) -> pl.DataFrame:
    """Summarize one positive-duration ground-truth metric family."""
    return (
        frame.select(
            pl.col(value_column).cast(pl.Float64).mean().alias("mean"),
            pl.col(value_column).cast(pl.Float64).std(ddof=1).alias("stddev"),
            pl.col(value_column).cast(pl.Float64).median().alias("median"),
            pl.col(value_column)
            .cast(pl.Float64)
            .quantile(0.95, interpolation="linear")
            .alias("p95"),
            pl.col(value_column).count().cast(pl.Int64).alias("defined_count"),
        )
        .with_columns(
            pl.lit(dataset_id).alias("dataset_id"),
            pl.lit(metric_name).alias("metric_name"),
        )
        .select(*GROUND_TRUTH_OVERVIEW_SCHEMA)
    )


def _duration_cohort_expr(*, duration_column: str, split_seconds: int):
    return (
        pl.when(pl.col(duration_column) <= float(split_seconds))
        .then(pl.lit(f"short_le_{split_seconds}s"))
        .otherwise(pl.lit(f"long_gt_{split_seconds}s"))
        .alias("duration_cohort")
    )


def _second_aligned_duration_seconds_expr(*, start_column: str, end_column: str):
    return (
        ((pl.col(end_column).cast(pl.Int64) // 1_000_000) - (pl.col(start_column).cast(pl.Int64) // 1_000_000))
        .cast(pl.Float64)
        .alias("duration_seconds")
    )


def _presence_second_count_expr(*, start_column: str, end_column: str):
    return (
        (pl.col(end_column).cast(pl.Int64) // 1_000_000)
        - (pl.col(start_column).cast(pl.Int64) // 1_000_000)
        + pl.lit(1, dtype=pl.Int64)
    ).cast(pl.Int64)


def _post_flow_byte_sending_rate_factor_expr(
    *,
    sampled_byte_size_column: str = "sampled_byte_size",
    sampled_duration_column: str = "sampled_duration_seconds",
    complete_byte_size_column: str = "complete_byte_size",
    complete_duration_column: str = "complete_duration_seconds",
):
    return (
        (
            pl.col(sampled_byte_size_column).cast(pl.Float64) / pl.col(sampled_duration_column).cast(pl.Float64)
        )
        / (
            pl.col(complete_byte_size_column).cast(pl.Float64)
            / pl.col(complete_duration_column).cast(pl.Float64)
        )
    ).cast(pl.Float64)


def _underestimation_bucket_expr(factor_column: str):
    return (
        pl.when(pl.col(factor_column) < 1.0)
        .then(pl.col(factor_column))
        .otherwise(None)
        .cast(pl.Float64)
    )


def _overestimation_bucket_expr(factor_column: str):
    return (
        pl.when(pl.col(factor_column) > 1.0)
        .then(pl.col(factor_column))
        .otherwise(None)
        .cast(pl.Float64)
    )


def _validate_short_flow_fragment_invariant(
    *,
    complete_flow_coverage_path: Path,
    duration_split_seconds: int,
) -> None:
    short_label = f"short_le_{duration_split_seconds}s"
    violating_count = _count_short_flow_fragment_violations(
        complete_flow_coverage_path=complete_flow_coverage_path,
        short_label=short_label,
    )
    if violating_count > 0:
        raise ValueError(
            "Short complete flows must not fragment under the shared inactivity timeout. "
            f"Found {violating_count} short flows with sampled_fragment_count > 1."
        )


def _build_coverage_summary(
    *,
    config: PipelineConfig,
    dataset_id: str,
    complete_flow_coverage_path: Path,
    sampled_fragment_metrics_path: Path,
    output_path: Path,
) -> None:
    """Compute completeness-style aggregates from baseline-flow coverage rows."""

    short_label = f"short_le_{config.methodology.duration_cohort_split_seconds}s"
    long_label = f"long_gt_{config.methodology.duration_cohort_split_seconds}s"
    summary_frames = [
        _aggregate_coverage_rows_from_path(
            complete_flow_coverage_path=complete_flow_coverage_path,
            dataset_id=dataset_id,
            duration_cohort=short_label,
            require_positive_duration=True,
            aggregate_name=FLOW_DETECTION_RATE_AGGREGATE,
        ),
        _aggregate_coverage_rows_from_path(
            complete_flow_coverage_path=complete_flow_coverage_path,
            dataset_id=dataset_id,
            duration_cohort=long_label,
            require_positive_duration=False,
            aggregate_name=FLOW_FRAGMENTATION_RATE_AGGREGATE,
        ),
        _aggregate_coverage_rows_from_path(
            complete_flow_coverage_path=complete_flow_coverage_path,
            dataset_id=dataset_id,
            duration_cohort=long_label,
            require_positive_duration=False,
            aggregate_name=SFLOW_FRAGMENTATION_RATE_AGGREGATE,
        ),
        _aggregate_coverage_rows_from_path(
            complete_flow_coverage_path=complete_flow_coverage_path,
            dataset_id=dataset_id,
            duration_cohort=long_label,
            require_positive_duration=False,
            aggregate_name=LONG_FLOW_DETECTION_RATE_AGGREGATE,
        ),
    ]
    for aggregate_name in PROPORTION_AGGREGATE_NAMES:
        summary_frames.append(
            _aggregate_sampled_flow_proportion_rows_from_path(
                sampled_fragment_metrics_path=sampled_fragment_metrics_path,
                dataset_id=dataset_id,
                aggregate_name=aggregate_name,
            )
        )
    summary_frames.append(
        _build_rate_one_proportion_summary_rows(
            complete_flow_coverage_path=complete_flow_coverage_path,
            dataset_id=dataset_id,
        )
    )
    _concat_or_empty(summary_frames, schema=COVERAGE_SUMMARY_SCHEMA).write_parquet(output_path)


def _aggregate_coverage_rows_from_path(
    *,
    complete_flow_coverage_path: Path,
    dataset_id: str,
    duration_cohort: str,
    require_positive_duration: bool,
    aggregate_name: str,
) -> pl.DataFrame:
    grouped = _stream_coverage_group_counts(
        complete_flow_coverage_path=complete_flow_coverage_path,
        duration_cohort=duration_cohort,
        require_positive_duration=require_positive_duration,
    )
    return _aggregate_coverage_grouped_rows(
        grouped=grouped,
        dataset_id=dataset_id,
        aggregate_name=aggregate_name,
    )


def _aggregate_coverage_grouped_rows(
    *,
    grouped: pl.DataFrame,
    dataset_id: str,
    aggregate_name: str,
) -> pl.DataFrame:
    """Aggregate one coverage metric family over complete flows.

    Aggregate meanings:
    - `flow_detection_rate` = detected complete flows / total complete flows
    - `flow_fragmentation_rate` = sampled fragments / total complete flows
    - `sflow_fragmentation_rate` = sampled fragments / detected complete flows
    - `long_flow_detection_rate` = detected complete flows / total complete flows
    """

    if grouped.is_empty():
        return pl.DataFrame(schema=COVERAGE_SUMMARY_SCHEMA)

    if aggregate_name == FLOW_DETECTION_RATE_AGGREGATE:
        numerator_expr = pl.col("detected_complete_flow_count")
        denominator_expr = pl.col("complete_flow_count")
    elif aggregate_name == LONG_FLOW_DETECTION_RATE_AGGREGATE:
        numerator_expr = pl.col("detected_complete_flow_count")
        denominator_expr = pl.col("complete_flow_count")
    elif aggregate_name == FLOW_FRAGMENTATION_RATE_AGGREGATE:
        numerator_expr = pl.col("sampled_fragment_count")
        denominator_expr = pl.col("complete_flow_count")
    elif aggregate_name == SFLOW_FRAGMENTATION_RATE_AGGREGATE:
        numerator_expr = pl.col("sampled_fragment_count")
        denominator_expr = pl.col("detected_complete_flow_count")
    else:
        raise ValueError(f"Unsupported coverage aggregate: {aggregate_name}")
    return grouped.select(
        pl.lit(dataset_id).alias("dataset_id"),
        "sampling_rate",
        "duration_cohort",
        pl.lit(aggregate_name).alias("aggregate_name"),
        numerator_expr.cast(pl.Int64).alias("numerator"),
        denominator_expr.cast(pl.Int64).alias("denominator"),
        pl.when(denominator_expr > 0)
        .then(numerator_expr / denominator_expr)
        .otherwise(None)
        .cast(pl.Float64)
        .alias("value"),
        "complete_flow_count",
        "detected_complete_flow_count",
        "sampled_fragment_count",
    )


def _aggregate_coverage_rows(
    *,
    source: pl.DataFrame,
    dataset_id: str,
    aggregate_name: str,
) -> pl.DataFrame:
    if source.is_empty():
        return pl.DataFrame(schema=COVERAGE_SUMMARY_SCHEMA)
    grouped = (
        source.group_by(["sampling_rate", "duration_cohort"])
        .agg(
            pl.len().cast(pl.Int64).alias("complete_flow_count"),
            pl.col("detected_flag").cast(pl.Int64).sum().cast(pl.Int64).alias("detected_complete_flow_count"),
            pl.col("sampled_fragment_count").sum().cast(pl.Int64).alias("sampled_fragment_count"),
        )
    )
    return _aggregate_coverage_grouped_rows(
        grouped=grouped,
        dataset_id=dataset_id,
        aggregate_name=aggregate_name,
    )


def _count_short_flow_fragment_violations(
    *,
    complete_flow_coverage_path: Path,
    short_label: str,
) -> int:
    violating_count = 0
    for batch in _iter_parquet_batches(
        complete_flow_coverage_path,
        columns=("duration_cohort", "sampled_fragment_count"),
    ):
        frame = pl.from_arrow(batch).filter(
            (pl.col("duration_cohort") == short_label)
            & (pl.col("sampled_fragment_count") > 1)
        )
        violating_count += frame.height
    return violating_count


def _stream_coverage_group_counts(
    *,
    complete_flow_coverage_path: Path,
    duration_cohort: str | None = None,
    sampling_rate: int | None = None,
    require_positive_duration: bool = False,
) -> pl.DataFrame:
    counts: dict[tuple[int, str], dict[str, int]] = {}
    columns = (
        "sampling_rate",
        "duration_cohort",
        "complete_duration_seconds",
        "detected_flag",
        "sampled_fragment_count",
    )
    for batch in _iter_parquet_batches(complete_flow_coverage_path, columns=columns):
        frame = pl.from_arrow(batch)
        filters = []
        if duration_cohort is not None:
            filters.append(pl.col("duration_cohort") == duration_cohort)
        if sampling_rate is not None:
            filters.append(pl.col("sampling_rate") == sampling_rate)
        if require_positive_duration:
            filters.append(pl.col("complete_duration_seconds") > 0)
        for filter_expr in filters:
            frame = frame.filter(filter_expr)
        if frame.is_empty():
            continue
        grouped = frame.group_by(["sampling_rate", "duration_cohort"]).agg(
            pl.len().cast(pl.Int64).alias("complete_flow_count"),
            pl.col("detected_flag")
            .fill_null(False)
            .cast(pl.Int64)
            .sum()
            .cast(pl.Int64)
            .alias("detected_complete_flow_count"),
            pl.col("sampled_fragment_count")
            .fill_null(0)
            .sum()
            .cast(pl.Int64)
            .alias("sampled_fragment_count"),
        )
        for row in grouped.iter_rows(named=True):
            key = (int(row["sampling_rate"]), str(row["duration_cohort"]))
            target = counts.setdefault(
                key,
                {
                    "complete_flow_count": 0,
                    "detected_complete_flow_count": 0,
                    "sampled_fragment_count": 0,
                },
            )
            target["complete_flow_count"] += int(row["complete_flow_count"])
            target["detected_complete_flow_count"] += int(row["detected_complete_flow_count"])
            target["sampled_fragment_count"] += int(row["sampled_fragment_count"])
    return _coverage_group_counts_frame(counts)


def _coverage_group_counts_frame(counts: dict[tuple[int, str], dict[str, int]]) -> pl.DataFrame:
    if not counts:
        return pl.DataFrame(
            schema={
                "sampling_rate": pl.Int64,
                "duration_cohort": pl.Utf8,
                "complete_flow_count": pl.Int64,
                "detected_complete_flow_count": pl.Int64,
                "sampled_fragment_count": pl.Int64,
            }
        )
    rows = [
        {
            "sampling_rate": sampling_rate,
            "duration_cohort": duration_cohort,
            "complete_flow_count": values["complete_flow_count"],
            "detected_complete_flow_count": values["detected_complete_flow_count"],
            "sampled_fragment_count": values["sampled_fragment_count"],
        }
        for (sampling_rate, duration_cohort), values in sorted(counts.items())
    ]
    return pl.DataFrame(rows, orient="row")


def _aggregate_sampled_flow_proportion_rows_from_path(
    *,
    sampled_fragment_metrics_path: Path,
    dataset_id: str,
    aggregate_name: str,
) -> pl.DataFrame:
    """Aggregate sampled-flow over/under proportions over sampled-fragment rows."""

    metric_column_by_aggregate = {
        FLOW_BYTE_SIZE_OVERESTIMATION_PROPORTION_AGGREGATE: "flow_byte_size_overestimation_factor",
        FLOW_BYTE_SIZE_UNDERESTIMATION_PROPORTION_AGGREGATE: "flow_byte_size_underestimation_factor",
        POST_FLOW_BYTE_SENDING_RATE_OVERESTIMATION_PROPORTION_AGGREGATE: (
            "post_flow_byte_sending_rate_overestimation_factor"
        ),
        POST_FLOW_BYTE_SENDING_RATE_UNDERESTIMATION_PROPORTION_AGGREGATE: (
            "post_flow_byte_sending_rate_underestimation_factor"
        ),
        ONLINE_FLOW_BYTE_SENDING_RATE_OVERESTIMATION_PROPORTION_AGGREGATE: (
            "online_flow_byte_sending_rate_overestimation_factor"
        ),
        ONLINE_FLOW_BYTE_SENDING_RATE_UNDERESTIMATION_PROPORTION_AGGREGATE: (
            "online_flow_byte_sending_rate_underestimation_factor"
        ),
    }
    metric_column = metric_column_by_aggregate.get(aggregate_name)
    if metric_column is None:
        raise ValueError(f"Unsupported sampled-flow proportion aggregate: {aggregate_name}")

    grouped = _stream_sampled_flow_proportion_group_counts(
        sampled_fragment_metrics_path=sampled_fragment_metrics_path,
        metric_column=metric_column,
    )
    if grouped.is_empty():
        return pl.DataFrame(schema=COVERAGE_SUMMARY_SCHEMA)

    return grouped.select(
        pl.lit(dataset_id).alias("dataset_id"),
        "sampling_rate",
        "duration_cohort",
        pl.lit(aggregate_name).alias("aggregate_name"),
        pl.col("matching_sampled_flow_count").cast(pl.Int64).alias("numerator"),
        pl.col("sampled_flow_count").cast(pl.Int64).alias("denominator"),
        pl.when(pl.col("sampled_flow_count") > 0)
        .then(pl.col("matching_sampled_flow_count") / pl.col("sampled_flow_count"))
        .otherwise(None)
        .cast(pl.Float64)
        .alias("value"),
        pl.lit(None, dtype=pl.Int64).alias("complete_flow_count"),
        pl.lit(None, dtype=pl.Int64).alias("detected_complete_flow_count"),
        pl.col("sampled_flow_count").cast(pl.Int64).alias("sampled_fragment_count"),
    )


def _stream_sampled_flow_proportion_group_counts(
    *,
    sampled_fragment_metrics_path: Path,
    metric_column: str,
) -> pl.DataFrame:
    counts: dict[tuple[int, str], dict[str, int]] = {}
    for batch in _iter_parquet_batches(
        sampled_fragment_metrics_path,
        columns=("sampling_rate", "duration_cohort", metric_column),
    ):
        frame = pl.from_arrow(batch)
        if frame.is_empty():
            continue
        grouped = frame.group_by(["sampling_rate", "duration_cohort"]).agg(
            pl.len().cast(pl.Int64).alias("sampled_flow_count"),
            pl.col(metric_column)
            .is_not_null()
            .cast(pl.Int64)
            .sum()
            .cast(pl.Int64)
            .alias("matching_sampled_flow_count"),
        )
        for row in grouped.iter_rows(named=True):
            key = (int(row["sampling_rate"]), str(row["duration_cohort"]))
            target = counts.setdefault(
                key,
                {
                    "sampled_flow_count": 0,
                    "matching_sampled_flow_count": 0,
                },
            )
            target["sampled_flow_count"] += int(row["sampled_flow_count"])
            target["matching_sampled_flow_count"] += int(row["matching_sampled_flow_count"])
    if not counts:
        return pl.DataFrame(
            schema={
                "sampling_rate": pl.Int64,
                "duration_cohort": pl.Utf8,
                "sampled_flow_count": pl.Int64,
                "matching_sampled_flow_count": pl.Int64,
            }
        )
    rows = [
        {
            "sampling_rate": sampling_rate,
            "duration_cohort": duration_cohort,
            "sampled_flow_count": values["sampled_flow_count"],
            "matching_sampled_flow_count": values["matching_sampled_flow_count"],
        }
        for (sampling_rate, duration_cohort), values in sorted(counts.items())
    ]
    return pl.DataFrame(rows, orient="row")


def _build_rate_one_proportion_summary_rows(
    *,
    complete_flow_coverage_path: Path,
    dataset_id: str,
) -> pl.DataFrame:
    rate_one_defined = _stream_coverage_group_counts(
        complete_flow_coverage_path=complete_flow_coverage_path,
        sampling_rate=RATE_ONE_SAMPLING_RATE,
        require_positive_duration=True,
    )
    if rate_one_defined.is_empty():
        return pl.DataFrame(schema=COVERAGE_SUMMARY_SCHEMA)
    rows: list[dict[str, object]] = []
    for row in rate_one_defined.iter_rows(named=True):
        for aggregate_name in PROPORTION_AGGREGATE_NAMES:
            rows.append(
                {
                    "dataset_id": dataset_id,
                    "sampling_rate": int(row["sampling_rate"]),
                    "duration_cohort": str(row["duration_cohort"]),
                    "aggregate_name": aggregate_name,
                    "numerator": 0,
                    "denominator": int(row["complete_flow_count"]),
                    "value": 0.0,
                    "complete_flow_count": None,
                    "detected_complete_flow_count": None,
                    "sampled_fragment_count": int(row["complete_flow_count"]),
                }
            )
    return pl.DataFrame(rows, schema=COVERAGE_SUMMARY_SCHEMA, orient="row")


def _build_sampled_fragment_metrics(
    *,
    config: PipelineConfig,
    dataset_id: str,
    packets_path: Path,
    baseline_flows_path: Path,
    sampling_manifest_path: Path,
    flow_fragment_mapping_path: Path,
    duration_split_seconds: int,
    output_path: Path,
) -> None:
    """Build one row per sampled fragment with mother-flow comparison metrics."""

    sampling_manifest = pl.read_parquet(sampling_manifest_path).sort("sampling_rate")
    if sampling_manifest.is_empty():
        raise ValueError("Metrics found no sampling runs while building sampled fragment metrics.")

    baseline = (
        pl.read_parquet(baseline_flows_path)
        .select(
            *config.methodology.flow_key_fields,
            pl.col("flow_id").alias("complete_flow_id"),
            pl.col("start_timestamp_us").cast(pl.Int64),
            pl.col("end_timestamp_us").cast(pl.Int64),
            pl.col("byte_count").cast(pl.Int64).alias("complete_byte_size"),
        )
        .with_columns(
            _second_aligned_duration_seconds_expr(
                start_column="start_timestamp_us",
                end_column="end_timestamp_us",
            ).alias("complete_duration_seconds"),
        )
        .with_columns(
            _duration_cohort_expr(
                duration_column="complete_duration_seconds",
                split_seconds=duration_split_seconds,
            )
        )
        .filter(pl.col("complete_duration_seconds") > 0)
    )
    artifact_dir = output_path.parent
    parts_dir = artifact_dir / f".{output_path.stem}_parts"
    shutil.rmtree(parts_dir, ignore_errors=True)
    parts_dir.mkdir(parents=True, exist_ok=True)
    part_paths: list[Path] = []
    try:
        with progress_bar(
            total=sampling_manifest.height,
            desc=f"{dataset_id}: fragment metrics",
            unit="rate",
            leave=False,
        ) as bar:
            for sampling_run in sampling_manifest.iter_rows(named=True):
                sampling_rate = int(sampling_run["sampling_rate"])
                sampled_flows_source_kind = str(
                    sampling_run.get("sampled_flows_source_kind") or "sampled_flows"
                )
                if sampled_flows_source_kind == BASELINE_IDENTITY_SOURCE_KIND:
                    emit_runtime_event(
                        f"[dataset {dataset_id}] fragment metrics 1:{sampling_rate} "
                        "skipped for baseline-identity source"
                    )
                    bar.update(1)
                    continue
                frame = _build_sampled_fragment_metrics_for_rate(
                    config=config,
                    dataset_id=dataset_id,
                    packets_path=packets_path,
                    baseline=baseline,
                    flow_fragment_mapping_path=flow_fragment_mapping_path,
                    sampling_rate=sampling_rate,
                    sampled_packets_path=Path(str(sampling_run["sampled_packets_path"])),
                    sampled_flows_path=Path(str(sampling_run["sampled_flows_path"])),
                )
                part_path = parts_dir / f"{sampling_rate:06d}x_sampled_fragment_metrics.parquet"
                frame.write_parquet(part_path)
                part_paths.append(part_path)
                bar.update(1)

        stream_copy_parquet_parts(
            input_paths=tuple(part_paths),
            output_path=output_path,
            empty_frame_factory=lambda: pl.DataFrame(schema=SAMPLED_FRAGMENT_METRICS_SCHEMA),
        )
    finally:
        shutil.rmtree(parts_dir, ignore_errors=True)


def _build_sampled_fragment_metrics_for_rate(
    *,
    config: PipelineConfig,
    dataset_id: str,
    packets_path: Path,
    baseline: pl.DataFrame,
    flow_fragment_mapping_path: Path,
    sampling_rate: int,
    sampled_packets_path: Path,
    sampled_flows_path: Path,
) -> pl.DataFrame:
    mapping = (
        pl.scan_parquet(flow_fragment_mapping_path)
        .filter(pl.col("sampling_rate") == sampling_rate)
        .select(
            "sampling_rate",
            "sampled_flow_id",
            "complete_flow_id",
            "sampled_fragment_ordinal",
            "observed_sampled_byte_count",
            "scaled_sampled_byte_count",
            "sampled_start_timestamp_us",
            "sampled_end_timestamp_us",
        )
        .with_columns(
            _second_aligned_duration_seconds_expr(
                start_column="sampled_start_timestamp_us",
                end_column="sampled_end_timestamp_us",
            ).alias("sampled_duration_seconds")
        )
        .filter(pl.col("sampled_duration_seconds").cast(pl.Float64) > 0)
        .join(baseline.lazy(), on="complete_flow_id", how="inner")
        .with_columns(
            pl.col("scaled_sampled_byte_count").cast(pl.Int64).alias("sampled_byte_size"),
        )
        .select(
            "sampling_rate",
            "sampled_flow_id",
            "complete_flow_id",
            "sampled_fragment_ordinal",
            "observed_sampled_byte_count",
            "sampled_duration_seconds",
            "sampled_byte_size",
            "complete_byte_size",
            "complete_duration_seconds",
            pl.col("start_timestamp_us").cast(pl.Int64).alias("complete_start_timestamp_us"),
            pl.col("end_timestamp_us").cast(pl.Int64).alias("complete_end_timestamp_us"),
            "duration_cohort",
            *config.methodology.flow_key_fields,
        )
        .collect()
    )
    if mapping.is_empty():
        return pl.DataFrame(schema=SAMPLED_FRAGMENT_METRICS_SCHEMA)

    relevant_complete_flows = baseline.join(
        mapping.select("complete_flow_id").unique(),
        on="complete_flow_id",
        how="semi",
    )
    complete_bytes_per_second = _aggregate_flow_bytes_by_second(
        packets_path=packets_path,
        flows_frame=relevant_complete_flows.select(
            *config.methodology.flow_key_fields,
            "complete_flow_id",
            "start_timestamp_us",
            "end_timestamp_us",
        ),
        flow_id_column="complete_flow_id",
        config=config,
    )
    sampled_flows = (
        pl.scan_parquet(sampled_flows_path)
        .select(
            "sampled_flow_id",
            *config.methodology.flow_key_fields,
            pl.col("start_timestamp_us").cast(pl.Int64),
            pl.col("end_timestamp_us").cast(pl.Int64),
        )
        .collect()
    )
    sampled_bytes_per_second = _aggregate_flow_bytes_by_second(
        packets_path=sampled_packets_path,
        flows_frame=sampled_flows,
        flow_id_column="sampled_flow_id",
        config=config,
    )
    online_rate_metrics = _build_online_flow_byte_rate_metrics(
        mapping=mapping,
        sampled_flows=sampled_flows,
        complete_bytes_per_second=complete_bytes_per_second,
        sampled_bytes_per_second=sampled_bytes_per_second,
        timeout_seconds=config.methodology.inactivity_timeout_seconds,
    )
    raw_size_factor = (
        pl.col("sampled_byte_size").cast(pl.Float64) / pl.col("complete_byte_size").cast(pl.Float64)
    )
    raw_post_rate_factor = _post_flow_byte_sending_rate_factor_expr()
    return (
        mapping.join(online_rate_metrics, on="sampled_flow_id", how="left")
        .with_columns(
            pl.when(pl.col("sampled_duration_seconds") > 0)
            .then(pl.col("sampled_byte_size").cast(pl.Float64) / pl.col("sampled_duration_seconds"))
            .otherwise(None)
            .cast(pl.Float64)
            .alias("sampled_byte_sending_rate"),
            (
                pl.col("complete_byte_size").cast(pl.Float64) / pl.col("complete_duration_seconds")
            )
            .cast(pl.Float64)
            .alias("complete_byte_sending_rate"),
            (
                pl.col("sampled_duration_seconds") / pl.col("complete_duration_seconds")
            )
            .cast(pl.Float64)
            .alias("flow_duration_underestimation_factor"),
            raw_size_factor.cast(pl.Float64).alias("flow_byte_size_factor"),
            pl.when(pl.col("sampled_duration_seconds") > 0)
            .then(raw_post_rate_factor)
            .otherwise(None)
            .cast(pl.Float64)
            .alias("post_flow_byte_sending_rate_factor"),
        )
        .with_columns(
            _underestimation_bucket_expr("flow_byte_size_factor").alias("flow_byte_size_underestimation_factor"),
            _overestimation_bucket_expr("flow_byte_size_factor").alias("flow_byte_size_overestimation_factor"),
            _underestimation_bucket_expr("post_flow_byte_sending_rate_factor")
            .alias("post_flow_byte_sending_rate_underestimation_factor"),
            _overestimation_bucket_expr("post_flow_byte_sending_rate_factor")
            .alias("post_flow_byte_sending_rate_overestimation_factor"),
        )
        .select(
            pl.lit(dataset_id).alias("dataset_id"),
            "sampling_rate",
            "duration_cohort",
            "sampled_flow_id",
            "complete_flow_id",
            "sampled_fragment_ordinal",
            "protocol",
            "observed_sampled_byte_count",
            "sampled_byte_size",
            "sampled_duration_seconds",
            "sampled_byte_sending_rate",
            "complete_byte_size",
            "complete_duration_seconds",
            "complete_byte_sending_rate",
            "flow_duration_underestimation_factor",
            "flow_byte_size_factor",
            "flow_byte_size_underestimation_factor",
            "flow_byte_size_overestimation_factor",
            "post_flow_byte_sending_rate_factor",
            "post_flow_byte_sending_rate_underestimation_factor",
            "post_flow_byte_sending_rate_overestimation_factor",
            pl.col("online_flow_byte_sending_rate_underestimation_factor")
            .cast(pl.Float64)
            .alias("online_flow_byte_sending_rate_underestimation_factor"),
            pl.col("online_flow_byte_sending_rate_overestimation_factor")
            .cast(pl.Float64)
            .alias("online_flow_byte_sending_rate_overestimation_factor"),
        )
    )


def _aggregate_flow_bytes_by_second(
    *,
    packets_path: Path,
    flows_frame: pl.DataFrame,
    flow_id_column: str,
    config: PipelineConfig,
) -> pl.DataFrame:
    if flows_frame.is_empty():
        return pl.DataFrame(
            {
                flow_id_column: pl.Series([], dtype=pl.Utf8),
                "second_start_timestamp_us": pl.Series([], dtype=pl.Int64),
                "bytes_in_second": pl.Series([], dtype=pl.Int64),
            }
        )
    flow_key_fields = list(config.methodology.flow_key_fields)
    byte_field = _resolve_byte_field(config.methodology.byte_basis)
    intervals = flows_frame.select(
        *flow_key_fields,
        pl.col(flow_id_column).cast(pl.Utf8),
        pl.col("start_timestamp_us").cast(pl.Int64).alias("flow_start_timestamp_us"),
        pl.col("end_timestamp_us").cast(pl.Int64).alias("flow_end_timestamp_us"),
    )
    work_dir = (
        build_artifact_paths(config).tmp_dir
        / "metrics_bytes_by_second"
        / f"{packets_path.stem}_{flow_id_column}"
    )
    shutil.rmtree(work_dir, ignore_errors=True)
    interval_dir = work_dir / "intervals"
    packet_dir = work_dir / "packets"
    result_dir = work_dir / "results"
    try:
        interval_paths = _partition_frame_by_flow_key(
            frame=intervals,
            partition_dir=interval_dir,
            flow_key_fields=tuple(flow_key_fields),
            partition_count=BYTES_BY_SECOND_PARTITION_COUNT,
            chunk_target_rows=config.runtime.chunk_target_rows,
        )
        packet_paths = _partition_packet_bytes_by_flow_key(
            packets_path=packets_path,
            partition_dir=packet_dir,
            flow_key_fields=tuple(flow_key_fields),
            flow_key_schema={field: intervals.schema[field] for field in flow_key_fields},
            byte_field=byte_field,
            partition_count=BYTES_BY_SECOND_PARTITION_COUNT,
            chunk_target_rows=config.runtime.chunk_target_rows,
        )
        result_dir.mkdir(parents=True, exist_ok=True)
        result_paths: list[Path] = []
        active_partition_ids = sorted(set(interval_paths).intersection(packet_paths))
        with progress_bar(
            total=max(len(active_partition_ids), 1),
            desc=f"{config.dataset.dataset_id}: {flow_id_column} bytes/second aggregation",
            unit="partition",
            leave=False,
        ) as bar:
            for partition_id in active_partition_ids:
                result_frame = _aggregate_flow_bytes_by_second_partition(
                    packet_partition_path=packet_paths[partition_id],
                    interval_partition_path=interval_paths[partition_id],
                    flow_key_fields=tuple(flow_key_fields),
                    flow_id_column=flow_id_column,
                )
                if not result_frame.is_empty():
                    result_path = result_dir / f"partition_{partition_id:04d}.parquet"
                    result_frame.write_parquet(result_path)
                    result_paths.append(result_path)
                bar.update(1)

        if not result_paths:
            return pl.DataFrame(
                {
                    flow_id_column: pl.Series([], dtype=pl.Utf8),
                    "second_start_timestamp_us": pl.Series([], dtype=pl.Int64),
                    "bytes_in_second": pl.Series([], dtype=pl.Int64),
                }
            )
        return pl.concat((pl.read_parquet(path) for path in result_paths), how="vertical")
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def _aggregate_flow_bytes_by_second_partition(
    *,
    packet_partition_path: Path,
    interval_partition_path: Path,
    flow_key_fields: tuple[str, ...],
    flow_id_column: str,
) -> pl.DataFrame:
    return (
        pl.scan_parquet(packet_partition_path)
        .sort([*flow_key_fields, "timestamp_us", "packet_index"])
        .join_asof(
            pl.scan_parquet(interval_partition_path).sort([*flow_key_fields, "flow_start_timestamp_us"]),
            left_on="timestamp_us",
            right_on="flow_start_timestamp_us",
            by=list(flow_key_fields),
            strategy="backward",
            check_sortedness=False,
        )
        .filter(
            pl.col(flow_id_column).is_not_null()
            & (pl.col("timestamp_us") <= pl.col("flow_end_timestamp_us"))
        )
        .with_columns(
            ((pl.col("timestamp_us") // 1_000_000) * 1_000_000)
            .cast(pl.Int64)
            .alias("second_start_timestamp_us")
        )
        .group_by([flow_id_column, "second_start_timestamp_us"])
        .agg(pl.col("packet_byte_count").sum().cast(pl.Int64).alias("bytes_in_second"))
        .collect()
    )


def _partition_frame_by_flow_key(
    *,
    frame: pl.DataFrame,
    partition_dir: Path,
    flow_key_fields: tuple[str, ...],
    partition_count: int,
    chunk_target_rows: int,
) -> dict[int, Path]:
    pq = _load_pyarrow_parquet()
    partition_dir.mkdir(parents=True, exist_ok=True)
    writers: dict[int, Any] = {}
    partition_paths: dict[int, Path] = {}
    chunk_size = max(chunk_target_rows, 1)
    try:
        for offset in range(0, frame.height, chunk_size):
            chunk = frame.slice(offset, chunk_size).with_columns(
                _flow_key_partition_expr(
                    flow_key_fields=flow_key_fields,
                    partition_count=partition_count,
                ).alias("_partition_id")
            )
            _write_partitioned_frame_chunks(
                frame=chunk,
                partition_dir=partition_dir,
                partition_paths=partition_paths,
                writers=writers,
                parquet_module=pq,
            )
    finally:
        for writer in writers.values():
            writer.close()
    return dict(sorted(partition_paths.items()))


def _partition_packet_bytes_by_flow_key(
    *,
    packets_path: Path,
    partition_dir: Path,
    flow_key_fields: tuple[str, ...],
    flow_key_schema: dict[str, pl.DataType],
    byte_field: str,
    partition_count: int,
    chunk_target_rows: int,
) -> dict[int, Path]:
    pq = _load_pyarrow_parquet()
    parquet_file = pq.ParquetFile(packets_path)
    partition_dir.mkdir(parents=True, exist_ok=True)
    writers: dict[int, Any] = {}
    partition_paths: dict[int, Path] = {}
    chunk_size = max(chunk_target_rows, 1)
    columns = _unique_columns(
        flow_key_fields,
        ("flow_eligible", "packet_index", "timestamp_us", byte_field),
    )
    try:
        with progress_bar(
            total=max(int(parquet_file.metadata.num_rows), 1),
            desc=f"{packets_path.stem}: bytes/second packet partitioning",
            unit="packet",
            leave=False,
        ) as bar:
            for record_batch in parquet_file.iter_batches(
                batch_size=chunk_size,
                columns=list(columns),
            ):
                if record_batch.num_rows == 0:
                    continue
                frame = (
                    pl.from_arrow(record_batch)
                    .filter(pl.col("flow_eligible"))
                    .select(
                        *[pl.col(field).cast(flow_key_schema[field]).alias(field) for field in flow_key_fields],
                        pl.col("packet_index").cast(pl.Int64),
                        pl.col("timestamp_us").cast(pl.Int64),
                        pl.col(byte_field).cast(pl.Int64).alias("packet_byte_count"),
                    )
                )
                if not frame.is_empty():
                    frame = frame.with_columns(
                        _flow_key_partition_expr(
                            flow_key_fields=flow_key_fields,
                            partition_count=partition_count,
                        ).alias("_partition_id")
                    )
                    _write_partitioned_frame_chunks(
                        frame=frame,
                        partition_dir=partition_dir,
                        partition_paths=partition_paths,
                        writers=writers,
                        parquet_module=pq,
                    )
                bar.update(record_batch.num_rows)
    finally:
        for writer in writers.values():
            writer.close()
    return dict(sorted(partition_paths.items()))


def _write_partitioned_frame_chunks(
    *,
    frame: pl.DataFrame,
    partition_dir: Path,
    partition_paths: dict[int, Path],
    writers: dict[int, Any],
    parquet_module: Any,
) -> None:
    for partition_key, partition_frame in frame.partition_by(
        "_partition_id",
        as_dict=True,
        maintain_order=False,
    ).items():
        partition_id = int(partition_key[0])
        output_path = partition_paths.get(partition_id)
        if output_path is None:
            output_path = partition_dir / f"partition_{partition_id:04d}.parquet"
            partition_paths[partition_id] = output_path
        output_frame = partition_frame.drop("_partition_id")
        table = output_frame.to_arrow()
        writer = writers.get(partition_id)
        if writer is None:
            writer = parquet_module.ParquetWriter(output_path, table.schema)
            writers[partition_id] = writer
        writer.write_table(table)


def _flow_key_partition_expr(
    *,
    flow_key_fields: tuple[str, ...],
    partition_count: int,
) -> pl.Expr:
    return _column_partition_expr(
        partition_columns=flow_key_fields,
        partition_count=partition_count,
    )


def _column_partition_expr(
    *,
    partition_columns: tuple[str, ...],
    partition_count: int,
) -> pl.Expr:
    return (pl.struct(list(partition_columns)).hash(seed=0) % partition_count).cast(pl.Int64)


def _unique_columns(*column_groups: Iterable[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(column for group in column_groups for column in group))


def _load_pyarrow_parquet():
    import pyarrow.parquet as pq

    return pq


def _iter_parquet_batches(
    path: Path,
    *,
    columns: Iterable[str],
    batch_size: int = SUMMARY_AGGREGATION_BATCH_SIZE,
):
    pq = _load_pyarrow_parquet()
    parquet_file = pq.ParquetFile(path)
    for record_batch in parquet_file.iter_batches(
        batch_size=max(batch_size, 1),
        columns=list(columns),
    ):
        if record_batch.num_rows == 0:
            continue
        yield record_batch


def _parquet_output_has_columns(path: Path, schema: dict[str, pl.DataType]) -> bool:
    if not path.exists():
        return False
    try:
        pq = _load_pyarrow_parquet()
        parquet_file = pq.ParquetFile(path)
        return set(schema).issubset(set(parquet_file.schema_arrow.names))
    except Exception:
        return False


def _concat_or_empty(frames: list[pl.DataFrame], *, schema: dict[str, pl.DataType]) -> pl.DataFrame:
    non_empty_frames = [frame for frame in frames if not frame.is_empty()]
    if not non_empty_frames:
        return pl.DataFrame(schema=schema)
    return pl.concat(non_empty_frames, how="vertical")


def _build_online_flow_byte_rate_metrics(
    *,
    mapping: pl.DataFrame,
    sampled_flows: pl.DataFrame,
    complete_bytes_per_second: pl.DataFrame,
    sampled_bytes_per_second: pl.DataFrame,
    timeout_seconds: int,
) -> pl.DataFrame:
    if mapping.is_empty():
        return pl.DataFrame(
            {
                "sampled_flow_id": pl.Series([], dtype=pl.Utf8),
                "online_flow_byte_sending_rate_underestimation_factor": pl.Series([], dtype=pl.Float64),
                "online_flow_byte_sending_rate_overestimation_factor": pl.Series([], dtype=pl.Float64),
            }
        )
    timeout_us = int(timeout_seconds * 1_000_000)
    complete_online_rates = (
        mapping.select(
            "complete_flow_id",
            "complete_start_timestamp_us",
            "complete_end_timestamp_us",
        )
        .unique()
        .with_columns(
            ((pl.col("complete_start_timestamp_us") // 1_000_000) * 1_000_000)
            .cast(pl.Int64)
            .alias("presence_start_us"),
            ((pl.col("complete_end_timestamp_us") // 1_000_000) * 1_000_000)
            .cast(pl.Int64)
            .alias("presence_end_us"),
        )
        .with_columns(
            pl.int_ranges(
                pl.col("presence_start_us"),
                pl.col("presence_end_us") + pl.lit(1_000_000, dtype=pl.Int64),
                step=1_000_000,
            ).alias("second_start_timestamp_us")
        )
        .explode("second_start_timestamp_us")
        .join(
            complete_bytes_per_second.rename({"bytes_in_second": "complete_bytes_in_second"}),
            on=["complete_flow_id", "second_start_timestamp_us"],
            how="left",
        )
        .with_columns(pl.col("complete_bytes_in_second").fill_null(0).cast(pl.Float64))
        .group_by("complete_flow_id")
        .agg(
            pl.col("complete_bytes_in_second")
            .mean()
            .cast(pl.Float64)
            .alias("complete_online_flow_byte_sending_rate")
        )
    )
    presence = (
        mapping.select("sampled_flow_id", "complete_flow_id", "sampling_rate").unique()
        .join(sampled_flows, on="sampled_flow_id", how="inner")
        .with_columns(
            ((pl.col("start_timestamp_us") // 1_000_000) * 1_000_000).cast(pl.Int64).alias("presence_start_us"),
            (((pl.col("end_timestamp_us") + timeout_us) // 1_000_000) * 1_000_000)
            .cast(pl.Int64)
            .alias("presence_end_us"),
        )
        .with_columns(
            pl.int_ranges(
                pl.col("presence_start_us"),
                pl.col("presence_end_us") + pl.lit(1_000_000, dtype=pl.Int64),
                step=1_000_000,
            ).alias("second_start_timestamp_us")
        )
        .explode("second_start_timestamp_us")
        .select("sampled_flow_id", "complete_flow_id", "sampling_rate", "second_start_timestamp_us")
    )
    per_second = (
        presence.join(
            sampled_bytes_per_second.rename({"bytes_in_second": "observed_sampled_bytes_in_second"}),
            on=["sampled_flow_id", "second_start_timestamp_us"],
            how="left",
        )
        .join(
            complete_bytes_per_second.rename({"bytes_in_second": "complete_bytes_in_second"}),
            on=["complete_flow_id", "second_start_timestamp_us"],
            how="left",
        )
        .join(
            complete_online_rates,
            on="complete_flow_id",
            how="left",
        )
        .with_columns(
            pl.col("observed_sampled_bytes_in_second").fill_null(0).cast(pl.Int64),
            pl.col("complete_bytes_in_second").fill_null(0).cast(pl.Int64),
        )
        .with_columns(
            (
                pl.col("observed_sampled_bytes_in_second").cast(pl.Int64) * pl.col("sampling_rate").cast(pl.Int64)
            )
            .cast(pl.Int64)
            .alias("scaled_sampled_bytes_in_second")
        )
        .with_columns(
            pl.when(
                (pl.col("scaled_sampled_bytes_in_second") == 0)
                & (pl.col("complete_bytes_in_second") == 0)
            )
            .then(pl.lit(1.0))
            .otherwise(
                pl.col("scaled_sampled_bytes_in_second").cast(pl.Float64)
                / pl.col("complete_online_flow_byte_sending_rate")
            )
            .cast(pl.Float64)
            .alias("online_flow_byte_sending_rate_factor")
        )
    )
    invalid_rows = per_second.filter(
        (pl.col("complete_bytes_in_second") == 0) & (pl.col("observed_sampled_bytes_in_second") > 0)
    )
    if not invalid_rows.is_empty():
        raise ValueError("Sampled per-second bytes exceeded mother-flow bytes in a second with zero baseline bytes.")
    retained_per_second = (
        per_second.filter(
            ~(
                (pl.col("scaled_sampled_bytes_in_second") == 0)
                & (pl.col("complete_bytes_in_second") == 0)
            )
        )
        .filter(pl.col("online_flow_byte_sending_rate_factor") != 1.0)
    )
    per_flow_means = retained_per_second.group_by("sampled_flow_id").agg(
        pl.col("online_flow_byte_sending_rate_factor")
        .mean()
        .cast(pl.Float64)
        .alias("online_flow_byte_sending_rate_factor")
    )
    return (
        mapping.select("sampled_flow_id")
        .unique()
        .join(per_flow_means, on="sampled_flow_id", how="left")
        .with_columns(
            _underestimation_bucket_expr("online_flow_byte_sending_rate_factor")
            .alias("online_flow_byte_sending_rate_underestimation_factor"),
            _overestimation_bucket_expr("online_flow_byte_sending_rate_factor")
            .alias("online_flow_byte_sending_rate_overestimation_factor"),
        )
        .select(
            "sampled_flow_id",
            "online_flow_byte_sending_rate_underestimation_factor",
            "online_flow_byte_sending_rate_overestimation_factor",
        )
    )


def _build_metric_summary(
    *,
    config: PipelineConfig,
    dataset_id: str,
    complete_flow_coverage_path: Path,
    sampled_fragment_metrics_path: Path,
    output_path: Path,
) -> None:
    """Summarize distortion-factor distributions with mean and standard deviation."""

    metric_columns = list(METRIC_SUMMARY_COLUMNS)
    summary: pl.DataFrame
    if _gpu_target_enabled(config, "metric_summary"):
        if _build_metric_summary_with_gpu(
            dataset_id=dataset_id,
            sampled_fragment_metrics_path=sampled_fragment_metrics_path,
            metric_columns=metric_columns,
            output_path=output_path,
            allow_fallback=config.runtime.gpu_fallback_cpu,
        ):
            summary = pl.read_parquet(output_path).select(*METRIC_SUMMARY_SCHEMA)
        else:
            summary = _build_metric_summary_frame(
                dataset_id=dataset_id,
                sampled_fragment_metrics_path=sampled_fragment_metrics_path,
                metric_columns=metric_columns,
            )
    else:
        summary = _build_metric_summary_frame(
            dataset_id=dataset_id,
            sampled_fragment_metrics_path=sampled_fragment_metrics_path,
            metric_columns=metric_columns,
        )
    summary = pl.concat(
        (
            summary,
            _build_rate_one_metric_summary_rows(
                complete_flow_coverage_path=complete_flow_coverage_path,
                dataset_id=dataset_id,
                metric_columns=metric_columns,
            ),
        ),
        how="vertical",
    )
    summary.write_parquet(output_path)


def _build_metric_summary_frame(
    *,
    dataset_id: str,
    sampled_fragment_metrics_path: Path,
    metric_columns: list[str],
) -> pl.DataFrame:
    stats = _stream_metric_summary_stats(
        sampled_fragment_metrics_path=sampled_fragment_metrics_path,
        metric_columns=metric_columns,
    )
    if not stats:
        return pl.DataFrame(schema=METRIC_SUMMARY_SCHEMA)
    rows: list[dict[str, object]] = []
    for (sampling_rate, duration_cohort, metric_name), values in sorted(stats.items()):
        defined_count = int(values["defined_count"])
        total = float(values["sum"])
        sum_squares = float(values["sum_squares"])
        mean = total / defined_count
        stddev = None
        if defined_count > 1:
            variance = (sum_squares - (total * total / defined_count)) / (defined_count - 1)
            stddev = sqrt(max(variance, 0.0))
        rows.append(
            {
                "dataset_id": dataset_id,
                "sampling_rate": sampling_rate,
                "duration_cohort": duration_cohort,
                "metric_name": metric_name,
                "mean": mean,
                "stddev": stddev,
                "defined_count": defined_count,
            }
        )
    return pl.DataFrame(rows, schema=METRIC_SUMMARY_SCHEMA, orient="row")


def _stream_metric_summary_stats(
    *,
    sampled_fragment_metrics_path: Path,
    metric_columns: list[str],
) -> dict[tuple[int, str, str], dict[str, float]]:
    stats: dict[tuple[int, str, str], dict[str, float]] = {}
    columns = ("sampling_rate", "duration_cohort", *metric_columns)
    for batch in _iter_parquet_batches(sampled_fragment_metrics_path, columns=columns):
        frame = pl.from_arrow(batch)
        if frame.is_empty():
            continue
        for metric_name in metric_columns:
            grouped = (
                frame.select(
                    "sampling_rate",
                    "duration_cohort",
                    pl.col(metric_name).cast(pl.Float64).alias("metric_value"),
                )
                .filter(pl.col("metric_value").is_not_null())
                .group_by(["sampling_rate", "duration_cohort"])
                .agg(
                    pl.len().cast(pl.Int64).alias("defined_count"),
                    pl.col("metric_value").sum().cast(pl.Float64).alias("sum"),
                    (pl.col("metric_value") * pl.col("metric_value"))
                    .sum()
                    .cast(pl.Float64)
                    .alias("sum_squares"),
                )
            )
            for row in grouped.iter_rows(named=True):
                key = (int(row["sampling_rate"]), str(row["duration_cohort"]), metric_name)
                target = stats.setdefault(
                    key,
                    {
                        "defined_count": 0.0,
                        "sum": 0.0,
                        "sum_squares": 0.0,
                    },
                )
                target["defined_count"] += float(row["defined_count"])
                target["sum"] += float(row["sum"])
                target["sum_squares"] += float(row["sum_squares"])
    return stats


def _build_rate_one_metric_summary_rows(
    *,
    complete_flow_coverage_path: Path,
    dataset_id: str,
    metric_columns: list[str],
) -> pl.DataFrame:
    rate_one_defined = _stream_coverage_group_counts(
        complete_flow_coverage_path=complete_flow_coverage_path,
        sampling_rate=RATE_ONE_SAMPLING_RATE,
        require_positive_duration=True,
    )
    if rate_one_defined.is_empty():
        return pl.DataFrame(schema=METRIC_SUMMARY_SCHEMA)

    rows: list[dict[str, object]] = []
    for row in rate_one_defined.iter_rows(named=True):
        for metric_name in metric_columns:
            rows.append(
                {
                    "dataset_id": dataset_id,
                    "sampling_rate": int(row["sampling_rate"]),
                    "duration_cohort": str(row["duration_cohort"]),
                    "metric_name": metric_name,
                    "mean": 1.0,
                    "stddev": 0.0,
                    "defined_count": int(row["complete_flow_count"]),
                }
            )
    return pl.DataFrame(rows, schema=METRIC_SUMMARY_SCHEMA, orient="row")


def _write_flow_analysis_values_txt(
    *,
    config: PipelineConfig,
    ground_truth_overview_path: Path,
    coverage_summary_path: Path,
    metric_summary_path: Path,
    output_path: Path,
) -> None:
    """Render the scalar text report from coverage and distortion summaries."""

    ground_truth_overview = pl.read_parquet(ground_truth_overview_path).sort("metric_name")
    coverage_summary = pl.read_parquet(coverage_summary_path).sort(
        ["sampling_rate", "duration_cohort", "aggregate_name"]
    )
    metric_summary = pl.read_parquet(metric_summary_path).sort(
        ["sampling_rate", "duration_cohort", "metric_name"]
    )
    short_label = f"short_le_{config.methodology.duration_cohort_split_seconds}s"
    long_label = f"long_gt_{config.methodology.duration_cohort_split_seconds}s"

    def _maybe_float(value):
        if value is None:
            return "NA"
        return f"{float(value):.6f}"

    def _metric_row(sampling_rate: int, duration_cohort: str, metric_name: str) -> tuple[str, str]:
        row = metric_summary.filter(
            (pl.col("sampling_rate") == sampling_rate)
            & (pl.col("duration_cohort") == duration_cohort)
            & (pl.col("metric_name") == metric_name)
        )
        if row.is_empty():
            return "NA", "NA"
        payload = row.row(0, named=True)
        return _maybe_float(payload["mean"]), _maybe_float(payload["stddev"])

    def _aggregate_value(sampling_rate: int, duration_cohort: str, aggregate_name: str) -> str:
        row = coverage_summary.filter(
            (pl.col("sampling_rate") == sampling_rate)
            & (pl.col("duration_cohort") == duration_cohort)
            & (pl.col("aggregate_name") == aggregate_name)
        )
        if row.is_empty():
            return "NA"
        return _maybe_float(row.row(0, named=True)["value"])

    def _ground_truth_value(metric_name: str, field_name: str) -> str:
        row = ground_truth_overview.filter(pl.col("metric_name") == metric_name)
        if row.is_empty():
            return "NA"
        return _maybe_float(row.row(0, named=True)[field_name])

    metric_name_pairs = (
        ("flow_duration_underestimation_factor", "Flow duration underestimation factor"),
        ("flow_byte_size_underestimation_factor", "Flow byte size underestimation factor"),
        ("flow_byte_size_overestimation_factor", "Flow byte size overestimation factor"),
        (
            "post_flow_byte_sending_rate_underestimation_factor",
            "Post flow byte sending rate underestimation factor",
        ),
        (
            "post_flow_byte_sending_rate_overestimation_factor",
            "Post flow byte sending rate overestimation factor",
        ),
        (
            "online_flow_byte_sending_rate_underestimation_factor",
            "Online flow byte sending rate underestimation factor",
        ),
        (
            "online_flow_byte_sending_rate_overestimation_factor",
            "Online flow byte sending rate overestimation factor",
        ),
    )
    proportion_aggregate_pairs = (
        (
            FLOW_BYTE_SIZE_UNDERESTIMATION_PROPORTION_AGGREGATE,
            "Flow proportion with underestimated flow size",
        ),
        (
            FLOW_BYTE_SIZE_OVERESTIMATION_PROPORTION_AGGREGATE,
            "Flow proportion with overestimated flow size",
        ),
        (
            POST_FLOW_BYTE_SENDING_RATE_UNDERESTIMATION_PROPORTION_AGGREGATE,
            "Flow proportion with underestimated Post-Analysis Flow sending rate",
        ),
        (
            POST_FLOW_BYTE_SENDING_RATE_OVERESTIMATION_PROPORTION_AGGREGATE,
            "Flow proportion with overestimated Post-Analysis Flow sending rate",
        ),
        (
            ONLINE_FLOW_BYTE_SENDING_RATE_UNDERESTIMATION_PROPORTION_AGGREGATE,
            "Flow proportion with underestimated Online-Per-Second Flow sending rate",
        ),
        (
            ONLINE_FLOW_BYTE_SENDING_RATE_OVERESTIMATION_PROPORTION_AGGREGATE,
            "Flow proportion with overestimated Online-Per-Second Flow sending rate",
        ),
    )

    sampling_rates = sorted(
        {int(value) for value in coverage_summary.get_column("sampling_rate").to_list()}
    )
    lines = [
        f"Dataset: {config.dataset.dataset_id}",
        f"Flow key: {', '.join(config.methodology.flow_key_fields)}",
        f"Inactivity timeout seconds: {config.methodology.inactivity_timeout_seconds}",
        f"Duration cohort split seconds: {config.methodology.duration_cohort_split_seconds}",
        f"Sampling method: {config.sampling.method.value}",
        f"Quota rounding: {config.sampling.quota_rounding.value}",
        f"Selector: {config.sampling.selector.value}",
        "Zero-duration cflow handling: exclude from comparative analyses",
        "Zero-duration sflow handling: exclude from subsequent analyses",
        "",
        "Ground truth overview (complete flows with duration > 0s)",
        f"Flow duration mean: {_ground_truth_value(GROUND_TRUTH_FLOW_DURATION_METRIC, 'mean')}",
        f"Flow duration stddev: {_ground_truth_value(GROUND_TRUTH_FLOW_DURATION_METRIC, 'stddev')}",
        f"Flow duration median: {_ground_truth_value(GROUND_TRUTH_FLOW_DURATION_METRIC, 'median')}",
        f"Flow duration p95: {_ground_truth_value(GROUND_TRUTH_FLOW_DURATION_METRIC, 'p95')}",
        f"Flow byte size mean: {_ground_truth_value(GROUND_TRUTH_FLOW_BYTE_SIZE_METRIC, 'mean')}",
        f"Flow byte size stddev: {_ground_truth_value(GROUND_TRUTH_FLOW_BYTE_SIZE_METRIC, 'stddev')}",
        f"Flow byte size median: {_ground_truth_value(GROUND_TRUTH_FLOW_BYTE_SIZE_METRIC, 'median')}",
        f"Flow byte size p95: {_ground_truth_value(GROUND_TRUTH_FLOW_BYTE_SIZE_METRIC, 'p95')}",
        (
            "Online flow byte sending rate mean: "
            f"{_ground_truth_value(GROUND_TRUTH_ONLINE_FLOW_BYTE_SENDING_RATE_METRIC, 'mean')}"
        ),
        (
            "Online flow byte sending rate stddev: "
            f"{_ground_truth_value(GROUND_TRUTH_ONLINE_FLOW_BYTE_SENDING_RATE_METRIC, 'stddev')}"
        ),
        (
            "Online flow byte sending rate median: "
            f"{_ground_truth_value(GROUND_TRUTH_ONLINE_FLOW_BYTE_SENDING_RATE_METRIC, 'median')}"
        ),
        (
            "Online flow byte sending rate p95: "
            f"{_ground_truth_value(GROUND_TRUTH_ONLINE_FLOW_BYTE_SENDING_RATE_METRIC, 'p95')}"
        ),
        (
            "Post flow byte sending rate mean: "
            f"{_ground_truth_value(GROUND_TRUTH_POST_FLOW_BYTE_SENDING_RATE_METRIC, 'mean')}"
        ),
        (
            "Post flow byte sending rate stddev: "
            f"{_ground_truth_value(GROUND_TRUTH_POST_FLOW_BYTE_SENDING_RATE_METRIC, 'stddev')}"
        ),
        (
            "Post flow byte sending rate median: "
            f"{_ground_truth_value(GROUND_TRUTH_POST_FLOW_BYTE_SENDING_RATE_METRIC, 'median')}"
        ),
        (
            "Post flow byte sending rate p95: "
            f"{_ground_truth_value(GROUND_TRUTH_POST_FLOW_BYTE_SENDING_RATE_METRIC, 'p95')}"
        ),
        "",
    ]
    for sampling_rate in sampling_rates:
        lines.append(f"Sampling rate 1:{sampling_rate}")
        lines.append(f"Flows having duration <= {config.methodology.duration_cohort_split_seconds}s")
        lines.append(
            f"Flow detection rate: {_aggregate_value(sampling_rate, short_label, FLOW_DETECTION_RATE_AGGREGATE)}"
        )
        for metric_name, label in metric_name_pairs:
            mean_value, stddev_value = _metric_row(sampling_rate, short_label, metric_name)
            lines.append(f"{label} mean: {mean_value}")
            lines.append(f"{label} stddev: {stddev_value}")
        for aggregate_name, label in proportion_aggregate_pairs:
            lines.append(f"{label}: {_aggregate_value(sampling_rate, short_label, aggregate_name)}")
        lines.append("")
        lines.append(f"Flows having duration > {config.methodology.duration_cohort_split_seconds}s")
        lines.append(
            f"Long flow fragmentation rate: {_aggregate_value(sampling_rate, long_label, FLOW_FRAGMENTATION_RATE_AGGREGATE)}"
        )
        lines.append(
            f"Sflow fragmentation rate: {_aggregate_value(sampling_rate, long_label, SFLOW_FRAGMENTATION_RATE_AGGREGATE)}"
        )
        lines.append(
            f"Long flow detection rate: {_aggregate_value(sampling_rate, long_label, LONG_FLOW_DETECTION_RATE_AGGREGATE)}"
        )
        for metric_name, label in metric_name_pairs:
            mean_value, stddev_value = _metric_row(sampling_rate, long_label, metric_name)
            lines.append(f"{label} mean: {mean_value}")
            lines.append(f"{label} stddev: {stddev_value}")
        for aggregate_name, label in proportion_aggregate_pairs:
            lines.append(f"{label}: {_aggregate_value(sampling_rate, long_label, aggregate_name)}")
        lines.append("")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")


def _empty_complete_flow_coverage_frame() -> pl.DataFrame:
    return pl.DataFrame(schema=COMPLETE_FLOW_COVERAGE_SCHEMA)


def _gpu_target_enabled(config: PipelineConfig, target_name: str) -> bool:
    return (
        config.runtime.gpu_mode.value == "low_risk_only"
        and target_name in config.runtime.gpu_targets
    )


def _build_coverage_summary_with_gpu(
    *,
    dataset_id: str,
    complete_flow_coverage_path: Path,
    duration_split_seconds: int,
    output_path: Path,
    allow_fallback: bool,
) -> bool:
    try:
        import cudf
    except Exception:
        return False

    try:
        frame = cudf.read_parquet(
            str(complete_flow_coverage_path),
            columns=[
                "sampling_rate",
                "duration_cohort",
                "complete_duration_seconds",
                "detected_flag",
                "sampled_fragment_count",
            ],
        )
        frame["detected_flag"] = frame["detected_flag"].astype("int64")
        short_label = f"short_le_{duration_split_seconds}s"
        long_label = f"long_gt_{duration_split_seconds}s"
        summary_frames = []

        def _empty_summary_frame():
            return cudf.DataFrame(
                {
                    "dataset_id": [],
                    "sampling_rate": [],
                    "duration_cohort": [],
                    "aggregate_name": [],
                    "numerator": [],
                    "denominator": [],
                    "value": [],
                    "complete_flow_count": [],
                    "detected_complete_flow_count": [],
                    "sampled_fragment_count": [],
                }
            )

        def _aggregate(source, aggregate_name: str):
            if len(source) == 0:
                return _empty_summary_frame()
            grouped = (
                source.groupby(["sampling_rate", "duration_cohort"])
                .agg(
                    {
                        "detected_flag": "sum",
                        "sampled_fragment_count": "sum",
                    }
                )
                .reset_index()
            )
            flow_counts = (
                source.groupby(["sampling_rate", "duration_cohort"])
                .size()
                .reset_index(name="complete_flow_count")
            )
            grouped = grouped.merge(flow_counts, on=["sampling_rate", "duration_cohort"], how="left")
            grouped = grouped.rename(columns={"detected_flag": "detected_complete_flow_count"})
            grouped["dataset_id"] = dataset_id
            grouped["aggregate_name"] = aggregate_name
            if aggregate_name == FLOW_DETECTION_RATE_AGGREGATE:
                grouped["numerator"] = grouped["detected_complete_flow_count"]
                grouped["denominator"] = grouped["complete_flow_count"]
            elif aggregate_name == LONG_FLOW_DETECTION_RATE_AGGREGATE:
                grouped["numerator"] = grouped["detected_complete_flow_count"]
                grouped["denominator"] = grouped["complete_flow_count"]
            elif aggregate_name == FLOW_FRAGMENTATION_RATE_AGGREGATE:
                grouped["numerator"] = grouped["sampled_fragment_count"]
                grouped["denominator"] = grouped["complete_flow_count"]
            elif aggregate_name == SFLOW_FRAGMENTATION_RATE_AGGREGATE:
                grouped["numerator"] = grouped["sampled_fragment_count"]
                grouped["denominator"] = grouped["detected_complete_flow_count"]
            else:
                raise ValueError(f"Unsupported coverage aggregate: {aggregate_name}")
            grouped["value"] = grouped["numerator"] / grouped["denominator"]
            grouped.loc[grouped["denominator"] == 0, "value"] = None
            return grouped

        short_source = frame[
            (frame["duration_cohort"] == short_label)
            & (frame["complete_duration_seconds"] > 0)
        ]
        long_source = frame[frame["duration_cohort"] == long_label]
        summary_frames.append(_aggregate(short_source, FLOW_DETECTION_RATE_AGGREGATE))
        summary_frames.append(_aggregate(long_source, FLOW_FRAGMENTATION_RATE_AGGREGATE))
        summary_frames.append(_aggregate(long_source, SFLOW_FRAGMENTATION_RATE_AGGREGATE))
        summary_frames.append(_aggregate(long_source, LONG_FLOW_DETECTION_RATE_AGGREGATE))

        cudf.concat(summary_frames, ignore_index=True)[
            [
                "dataset_id",
                "sampling_rate",
                "duration_cohort",
                "aggregate_name",
                "numerator",
                "denominator",
                "value",
                "complete_flow_count",
                "detected_complete_flow_count",
                "sampled_fragment_count",
            ]
        ].to_parquet(str(output_path), index=False)
        emit_runtime_event(f"[metrics] GPU summary built -> {output_path.name}")
        return True
    except Exception:
        if not allow_fallback:
            raise
        emit_runtime_event("[metrics] GPU coverage_summary failed; falling back to CPU")
        return False


def _build_metric_summary_with_gpu(
    *,
    dataset_id: str,
    sampled_fragment_metrics_path: Path,
    metric_columns: list[str],
    output_path: Path,
    allow_fallback: bool,
) -> bool:
    try:
        import cudf
    except Exception:
        return False

    try:
        frame = cudf.read_parquet(
            str(sampled_fragment_metrics_path),
            columns=["sampling_rate", "duration_cohort", *metric_columns],
        )
        melted = frame.melt(
            id_vars=["sampling_rate", "duration_cohort"],
            value_vars=metric_columns,
            var_name="metric_name",
            value_name="metric_value",
        ).dropna()
        summary = (
            melted.groupby(["sampling_rate", "duration_cohort", "metric_name"])["metric_value"]
            .agg(["mean", "std", "count"])
            .reset_index()
            .rename(columns={"std": "stddev", "count": "defined_count"})
        )
        summary["dataset_id"] = dataset_id
        summary[
            [
                "dataset_id",
                "sampling_rate",
                "duration_cohort",
                "metric_name",
                "mean",
                "stddev",
                "defined_count",
            ]
        ].to_parquet(str(output_path), index=False)
        emit_runtime_event(f"[metrics] GPU summary built -> {output_path.name}")
        return True
    except Exception:
        if not allow_fallback:
            raise
        emit_runtime_event("[metrics] GPU metric_summary failed; falling back to CPU")
        return False
