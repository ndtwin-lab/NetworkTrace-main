"""Sampled-fragment to complete-flow mapping."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import shutil
from typing import Any, Iterable

import polars as pl

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .constants import PREFERRED_TABULAR_FORMAT
from .logging import emit_runtime_event, progress_bar
from .parquet_streaming import stream_copy_parquet_parts
from .types import ArtifactContract, ModuleName

BASELINE_IDENTITY_SOURCE_KIND = "baseline_identity"
FRAGMENT_MAPPING_PARTITION_COUNT = 256

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.FRAGMENT_MAPPING,
    description="Map each sampled flow fragment to exactly one complete baseline flow.",
    inputs=(
        "baseline flows",
        "sampled flows",
        "sampling manifest",
        "flow-key definition",
    ),
    outputs=(
        ArtifactContract(
            name="flow_fragment_mapping",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_flow_fragment_mapping.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="One row per sampled fragment mapped to one complete flow.",
        ),
    ),
    implemented=True,
)

FLOW_FRAGMENT_MAPPING_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "sampling_method": pl.Utf8,
    "quota_rounding": pl.Utf8,
    "selector": pl.Utf8,
    "sampled_flow_id": pl.Utf8,
    "complete_flow_id": pl.Utf8,
    "sampled_start_timestamp_us": pl.Int64,
    "sampled_end_timestamp_us": pl.Int64,
    "sampled_fragment_ordinal": pl.Int64,
    "observed_sampled_packet_count": pl.Int64,
    "observed_sampled_byte_count": pl.Int64,
    "scaled_sampled_packet_count": pl.Int64,
    "scaled_sampled_byte_count": pl.Int64,
    "sampled_duration_seconds": pl.Float64,
    "sampled_packet_sending_rate": pl.Float64,
    "sampled_byte_sending_rate": pl.Float64,
}


@dataclass(frozen=True)
class FragmentMappingStats:
    """Bounded mapping output statistics for one sampled rate."""

    part_paths: tuple[Path, ...]
    mapped_fragment_count: int
    observed_sampled_packet_count: int


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def run_module(config: PipelineConfig) -> Path:
    """Materialize the sampled-fragment to complete-flow mapping table."""

    artifact_paths = build_artifact_paths(config)
    if not artifact_paths.baseline_flows.exists():
        raise FileNotFoundError(
            f"Baseline flow table is missing. Run {ModuleName.FLOW_CONSTRUCTION} first: {artifact_paths.baseline_flows}"
        )
    if not artifact_paths.sampling_manifest.exists():
        raise FileNotFoundError(
            f"Sampling manifest is missing. Run {ModuleName.SAMPLING} first: {artifact_paths.sampling_manifest}"
        )

    sampling_manifest = pl.read_parquet(artifact_paths.sampling_manifest).sort("sampling_rate")
    if sampling_manifest.is_empty():
        raise ValueError("Fragment mapping found no sampling runs.")

    artifact_paths.results_tables_dir.mkdir(parents=True, exist_ok=True)
    mapping_parts_dir = artifact_paths.tmp_dir / "mapping_parts"
    shutil.rmtree(mapping_parts_dir, ignore_errors=True)
    mapping_parts_dir.mkdir(parents=True, exist_ok=True)
    mapping_part_paths: list[Path] = []

    try:
        baseline_partition_paths = _partition_baseline_flows(
            baseline_flows_path=artifact_paths.baseline_flows,
            partition_dir=mapping_parts_dir / "baseline_partitions",
            config=config,
        )
        with progress_bar(
            total=sampling_manifest.height,
            desc=f"{config.dataset.dataset_id}: fragment mapping",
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
                        f"[dataset {config.dataset.dataset_id}] fragment mapping 1:{sampling_rate} "
                        "skipped for baseline-identity source"
                    )
                    bar.update(1)
                    continue
                emit_runtime_event(
                    f"[dataset {config.dataset.dataset_id}] fragment mapping 1:{sampling_rate} starting"
                )
                sampled_flows_path = Path(str(sampling_run["sampled_flows_path"]))
                mapping_stats = _materialize_rate_fragment_mapping(
                    sampled_flows_path=sampled_flows_path,
                    baseline_partition_paths=baseline_partition_paths,
                    mapping_parts_dir=mapping_parts_dir,
                    sampling_rate=sampling_rate,
                    config=config,
                )
                expected_sampled_flow_count = int(sampling_run["sampled_flow_count"])
                if mapping_stats.mapped_fragment_count != expected_sampled_flow_count:
                    raise ValueError(
                        "Every sampled flow fragment must map to exactly one complete flow. "
                        f"Expected {expected_sampled_flow_count} mapped fragments for 1:{sampling_rate}, "
                        f"found {mapping_stats.mapped_fragment_count}."
                    )
                expected_packet_count = int(sampling_run["flow_eligible_sampled_packet_count"])
                if mapping_stats.observed_sampled_packet_count != expected_packet_count:
                    raise ValueError(
                        "A reconstructed sampled flow packet could not be matched to any complete-flow interval."
                    )

                mapping_part_paths.extend(mapping_stats.part_paths)
                bar.update(1)

        stream_copy_parquet_parts(
            input_paths=tuple(mapping_part_paths),
            output_path=artifact_paths.flow_fragment_mapping,
            empty_frame_factory=_empty_flow_fragment_mapping_frame,
        )
    finally:
        shutil.rmtree(mapping_parts_dir, ignore_errors=True)
    return artifact_paths.flow_fragment_mapping


def _partition_baseline_flows(
    *,
    baseline_flows_path: Path,
    partition_dir: Path,
    config: PipelineConfig,
) -> dict[int, Path]:
    emit_runtime_event(f"[dataset {config.dataset.dataset_id}] fragment mapping baseline partitioning starting")
    partition_paths = _partition_parquet_by_flow_key(
        input_path=baseline_flows_path,
        partition_dir=partition_dir,
        columns=_unique_columns(
            config.methodology.flow_key_fields,
            ("flow_id", "start_timestamp_us", "end_timestamp_us"),
        ),
        flow_key_fields=config.methodology.flow_key_fields,
        partition_count=FRAGMENT_MAPPING_PARTITION_COUNT,
        chunk_target_rows=config.runtime.chunk_target_rows,
        progress_desc=f"{config.dataset.dataset_id}: baseline mapping partitions",
    )
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] fragment mapping baseline partitioning completed "
        f"with {len(partition_paths)} active partitions"
    )
    return partition_paths


def _materialize_rate_fragment_mapping(
    *,
    sampled_flows_path: Path,
    baseline_partition_paths: dict[int, Path],
    mapping_parts_dir: Path,
    sampling_rate: int,
    config: PipelineConfig,
) -> FragmentMappingStats:
    rate_dir = mapping_parts_dir / f"{sampling_rate:06d}x"
    sampled_partition_dir = rate_dir / "sampled_partitions"
    matched_partition_dir = rate_dir / "matched_partitions"
    sampled_partition_paths = _partition_sampled_flows(
        sampled_flows_path=sampled_flows_path,
        partition_dir=sampled_partition_dir,
        sampling_rate=sampling_rate,
        config=config,
    )
    matched_partition_dir.mkdir(parents=True, exist_ok=True)

    mapped_fragment_count = 0
    observed_sampled_packet_count = 0
    mapping_part_paths: list[Path] = []
    active_partition_ids = sorted(sampled_partition_paths)
    with progress_bar(
        total=max(len(active_partition_ids), 1),
        desc=f"{config.dataset.dataset_id}: {sampling_rate}x fragment partition mapping",
        unit="partition",
        leave=False,
    ) as bar:
        for partition_id in active_partition_ids:
            sampled_partition_path = sampled_partition_paths[partition_id]
            baseline_partition_path = baseline_partition_paths.get(partition_id)
            if baseline_partition_path is None:
                mapping_frame = _empty_flow_fragment_mapping_frame()
            else:
                mapping_frame = _match_sampled_flows_to_complete_flows(
                    sampled_flows_path=sampled_partition_path,
                    baseline_flows_path=baseline_partition_path,
                    config=config,
                ).collect()

            mapped_fragment_count += mapping_frame.height
            if not mapping_frame.is_empty():
                observed_sampled_packet_count += int(
                    mapping_frame.get_column("observed_sampled_packet_count").sum()
                )
                mapping_part_path = (
                    matched_partition_dir
                    / f"{sampling_rate:06d}x_partition_{partition_id:04d}_flow_fragment_mapping.parquet"
                )
                mapping_frame.write_parquet(mapping_part_path)
                mapping_part_paths.append(mapping_part_path)
            bar.update(1)

    shutil.rmtree(sampled_partition_dir, ignore_errors=True)
    return FragmentMappingStats(
        part_paths=tuple(mapping_part_paths),
        mapped_fragment_count=mapped_fragment_count,
        observed_sampled_packet_count=observed_sampled_packet_count,
    )


def _partition_sampled_flows(
    *,
    sampled_flows_path: Path,
    partition_dir: Path,
    sampling_rate: int,
    config: PipelineConfig,
) -> dict[int, Path]:
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] fragment mapping 1:{sampling_rate} "
        "sampled-flow partitioning starting"
    )
    partition_paths = _partition_parquet_by_flow_key(
        input_path=sampled_flows_path,
        partition_dir=partition_dir,
        columns=_unique_columns(
            config.methodology.flow_key_fields,
            (
                "dataset_id",
                "sampling_rate",
                "sampling_method",
                "quota_rounding",
                "selector",
                "sampled_flow_id",
                "start_timestamp_us",
                "end_timestamp_us",
                "sampled_packet_count",
                "sampled_byte_count",
                "estimated_packet_count",
                "estimated_byte_count",
                "duration_seconds",
                "sending_rate_packets_per_second",
                "sending_rate_bytes_per_second",
            ),
        ),
        flow_key_fields=config.methodology.flow_key_fields,
        partition_count=FRAGMENT_MAPPING_PARTITION_COUNT,
        chunk_target_rows=config.runtime.chunk_target_rows,
        progress_desc=f"{config.dataset.dataset_id}: {sampling_rate}x sampled mapping partitions",
    )
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] fragment mapping 1:{sampling_rate} "
        f"sampled-flow partitioning completed with {len(partition_paths)} active partitions"
    )
    return partition_paths


def _partition_parquet_by_flow_key(
    *,
    input_path: Path,
    partition_dir: Path,
    columns: tuple[str, ...],
    flow_key_fields: tuple[str, ...],
    partition_count: int,
    chunk_target_rows: int,
    progress_desc: str,
) -> dict[int, Path]:
    pq = _load_pyarrow_parquet()
    parquet_file = pq.ParquetFile(input_path)
    partition_dir.mkdir(parents=True, exist_ok=True)
    writers: dict[int, Any] = {}
    partition_paths: dict[int, Path] = {}
    chunk_size = max(chunk_target_rows, 1)
    try:
        with progress_bar(
            total=max(int(parquet_file.metadata.num_rows), 1),
            desc=progress_desc,
            unit="row",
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
                    .select(*columns)
                    .with_columns(
                        _flow_key_partition_expr(
                            flow_key_fields=flow_key_fields,
                            partition_count=partition_count,
                        ).alias("_partition_id")
                    )
                )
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
                    output_frame = partition_frame.drop("_partition_id").select(*columns)
                    table = output_frame.to_arrow()
                    writer = writers.get(partition_id)
                    if writer is None:
                        writer = pq.ParquetWriter(output_path, table.schema)
                        writers[partition_id] = writer
                    writer.write_table(table)
                bar.update(frame.height)
    finally:
        for writer in writers.values():
            writer.close()
    return dict(sorted(partition_paths.items()))


def _flow_key_partition_expr(
    *,
    flow_key_fields: tuple[str, ...],
    partition_count: int,
) -> pl.Expr:
    return (pl.struct(list(flow_key_fields)).hash(seed=0) % partition_count).cast(pl.Int64)


def _unique_columns(*column_groups: Iterable[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(column for group in column_groups for column in group))


def _load_pyarrow_parquet():
    import pyarrow.parquet as pq

    return pq


def _match_sampled_flows_to_complete_flows(
    *,
    sampled_flows_path: Path,
    baseline_flows_path: Path,
    config: PipelineConfig,
) -> pl.LazyFrame:
    sampled_schema = pl.read_parquet_schema(sampled_flows_path)
    if sampled_schema is None:
        return _empty_flow_fragment_mapping_frame().lazy()

    baseline_schema = pl.read_parquet_schema(baseline_flows_path)
    baseline_intervals = (
        pl.scan_parquet(baseline_flows_path)
        .select(
            *config.methodology.flow_key_fields,
            pl.col("flow_id").alias("complete_flow_id"),
            pl.col("start_timestamp_us").cast(pl.Int64).alias("complete_start_timestamp_us"),
            pl.col("end_timestamp_us").cast(pl.Int64).alias("complete_end_timestamp_us"),
        )
        .sort([*config.methodology.flow_key_fields, "complete_start_timestamp_us"])
    )
    matched = (
        pl.scan_parquet(sampled_flows_path)
        .select(
            *[
                pl.col(field).cast(baseline_schema[field] if field in baseline_schema else sampled_schema[field]).alias(field)
                for field in config.methodology.flow_key_fields
            ],
            pl.col("dataset_id").cast(pl.Utf8),
            pl.col("sampling_rate").cast(pl.Int64),
            pl.col("sampling_method").cast(pl.Utf8),
            pl.col("quota_rounding").cast(pl.Utf8),
            pl.col("selector").cast(pl.Utf8),
            pl.col("sampled_flow_id").cast(pl.Utf8),
            pl.col("start_timestamp_us").cast(pl.Int64).alias("sampled_start_timestamp_us"),
            pl.col("end_timestamp_us").cast(pl.Int64).alias("sampled_end_timestamp_us"),
            pl.col("sampled_packet_count").cast(pl.Int64).alias("observed_sampled_packet_count"),
            pl.col("sampled_byte_count").cast(pl.Int64).alias("observed_sampled_byte_count"),
            pl.col("estimated_packet_count").cast(pl.Int64).alias("scaled_sampled_packet_count"),
            pl.col("estimated_byte_count").cast(pl.Int64).alias("scaled_sampled_byte_count"),
            pl.col("duration_seconds").cast(pl.Float64).alias("sampled_duration_seconds"),
            pl.col("sending_rate_packets_per_second").cast(pl.Float64).alias("sampled_packet_sending_rate"),
            pl.col("sending_rate_bytes_per_second").cast(pl.Float64).alias("sampled_byte_sending_rate"),
        )
        .sort([*config.methodology.flow_key_fields, "sampled_start_timestamp_us", "sampled_flow_id"])
        .join_asof(
            baseline_intervals,
            left_on="sampled_start_timestamp_us",
            right_on="complete_start_timestamp_us",
            by=list(config.methodology.flow_key_fields),
            strategy="backward",
            check_sortedness=False,
        )
        .filter(
            pl.col("complete_flow_id").is_not_null()
            & (pl.col("sampled_end_timestamp_us") <= pl.col("complete_end_timestamp_us"))
        )
        .sort(["sampling_rate", "complete_flow_id", "sampled_start_timestamp_us", "sampled_flow_id"])
        .with_columns(
            (
                pl.col("sampled_flow_id").cum_count().over(["sampling_rate", "complete_flow_id"]).cast(pl.Int64)
            ).alias("sampled_fragment_ordinal")
        )
        .select(
            "dataset_id",
            "sampling_rate",
            "sampling_method",
            "quota_rounding",
            "selector",
            "sampled_flow_id",
            "complete_flow_id",
            "sampled_start_timestamp_us",
            "sampled_end_timestamp_us",
            "sampled_fragment_ordinal",
            "observed_sampled_packet_count",
            "observed_sampled_byte_count",
            "scaled_sampled_packet_count",
            "scaled_sampled_byte_count",
            "sampled_duration_seconds",
            "sampled_packet_sending_rate",
            "sampled_byte_sending_rate",
        )
    )
    return matched


def _empty_flow_fragment_mapping_frame() -> pl.DataFrame:
    return pl.DataFrame(schema=FLOW_FRAGMENT_MAPPING_SCHEMA)
