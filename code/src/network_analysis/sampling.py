"""Sampling module implementation for deterministic global first-of-N fanout."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import gc
from pathlib import Path
import shutil
from time import perf_counter
from typing import Iterator

import polars as pl

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .constants import PREFERRED_TABULAR_FORMAT
from .flow_construction import (
    _assemble_baseline_flows,
    _build_flow_parts_from_partitions,
    _flow_sort_key,
    _iter_sorted_flow_rows,
    _partition_eligible_packets,
)
from .logging import emit_runtime_event, format_elapsed, progress_bar
from .parquet_streaming import stream_copy_parquet_parts, stream_write_parquet_frames
from .types import ArtifactContract, ArtifactKind, ModuleName

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.SAMPLING,
    description="Generate sampled packet and sampled flow artefacts from the frozen global sampling plan.",
    inputs=(
        "canonical packet table",
        "baseline flows",
        "sampling plan",
        "sampling rates",
        "deterministic global first-of-N selector",
    ),
    outputs=(
        ArtifactContract(
            name="sampled_packets",
            relative_path_template="cache/processed/{dataset_id}/sampled_packets/",
            format=PREFERRED_TABULAR_FORMAT,
            description="Directory for per-rate sampled packet tables.",
            kind=ArtifactKind.DIRECTORY,
        ),
        ArtifactContract(
            name="sampled_flows",
            relative_path_template="cache/processed/{dataset_id}/sampled_flows/",
            format=PREFERRED_TABULAR_FORMAT,
            description="Directory for per-rate sampled flow tables.",
            kind=ArtifactKind.DIRECTORY,
        ),
        ArtifactContract(
            name="sampling_run_manifest",
            relative_path_template="results/{dataset_id}/meta/sampling_runs.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Structured metadata for each per-rate sampled-packet and sampled-flow run.",
        ),
    ),
    implemented=True,
)

SAMPLED_PACKET_COLUMNS = (
    "dataset_id",
    "sampling_rate",
    "sampling_method",
    "quota_rounding",
    "selector",
    "source_discovery_index",
    "source_member_index",
    "source_file",
    "packet_index",
    "source_packet_index",
    "timestamp_us",
    "timestamp",
    "captured_len",
    "wire_len",
    "protocol",
    "src_ip",
    "dst_ip",
    "src_port",
    "dst_port",
    "tcp_flags",
    "flow_eligible",
    "flow_ineligible_reason",
)

CANONICAL_PACKET_COLUMNS_FOR_SAMPLING = (
    "source_discovery_index",
    "source_member_index",
    "source_file",
    "packet_index",
    "source_packet_index",
    "timestamp_us",
    "timestamp",
    "captured_len",
    "wire_len",
    "protocol",
    "src_ip",
    "dst_ip",
    "src_port",
    "dst_port",
    "tcp_flags",
    "flow_eligible",
    "flow_ineligible_reason",
)

SAMPLED_PACKET_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "sampling_method": pl.Utf8,
    "quota_rounding": pl.Utf8,
    "selector": pl.Utf8,
    "source_discovery_index": pl.Int64,
    "source_member_index": pl.Int64,
    "source_file": pl.Utf8,
    "packet_index": pl.Int64,
    "source_packet_index": pl.Int64,
    "timestamp_us": pl.Int64,
    "timestamp": pl.Datetime(time_unit="us", time_zone="UTC"),
    "captured_len": pl.Int64,
    "wire_len": pl.Int64,
    "protocol": pl.Utf8,
    "src_ip": pl.Utf8,
    "dst_ip": pl.Utf8,
    "src_port": pl.Int32,
    "dst_port": pl.Int32,
    "tcp_flags": pl.Utf8,
    "flow_eligible": pl.Boolean,
    "flow_ineligible_reason": pl.Utf8,
}

SAMPLED_FLOW_COLUMNS = (
    "dataset_id",
    "sampling_rate",
    "sampling_method",
    "quota_rounding",
    "selector",
    "sampled_flow_id",
    "src_ip",
    "dst_ip",
    "src_port",
    "dst_port",
    "protocol",
    "flow_sequence",
    "start_timestamp_us",
    "end_timestamp_us",
    "start_ts",
    "end_ts",
    "start_packet_index",
    "end_packet_index",
    "duration_seconds",
    "sampled_packet_count",
    "sampled_byte_count",
    "estimated_packet_count",
    "estimated_byte_count",
    "sending_rate_packets_per_second",
    "sending_rate_bytes_per_second",
    "size_basis",
    "byte_basis",
)

SAMPLED_FLOW_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "sampling_method": pl.Utf8,
    "quota_rounding": pl.Utf8,
    "selector": pl.Utf8,
    "sampled_flow_id": pl.Utf8,
    "src_ip": pl.Utf8,
    "dst_ip": pl.Utf8,
    "src_port": pl.Int32,
    "dst_port": pl.Int32,
    "protocol": pl.Utf8,
    "flow_sequence": pl.Int64,
    "start_timestamp_us": pl.Int64,
    "end_timestamp_us": pl.Int64,
    "start_ts": pl.Datetime(time_unit="us", time_zone="UTC"),
    "end_ts": pl.Datetime(time_unit="us", time_zone="UTC"),
    "start_packet_index": pl.Int64,
    "end_packet_index": pl.Int64,
    "duration_seconds": pl.Float64,
    "sampled_packet_count": pl.Int64,
    "sampled_byte_count": pl.Int64,
    "estimated_packet_count": pl.Int64,
    "estimated_byte_count": pl.Int64,
    "sending_rate_packets_per_second": pl.Float64,
    "sending_rate_bytes_per_second": pl.Float64,
    "size_basis": pl.Utf8,
    "byte_basis": pl.Utf8,
}

SAMPLING_MANIFEST_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "sampling_method": pl.Utf8,
    "quota_rounding": pl.Utf8,
    "selector": pl.Utf8,
    "sampled_packet_count": pl.Int64,
    "flow_eligible_sampled_packet_count": pl.Int64,
    "sampled_flow_count": pl.Int64,
    "sampled_packets_source_kind": pl.Utf8,
    "sampled_packets_path": pl.Utf8,
    "sampled_flows_source_kind": pl.Utf8,
    "sampled_flows_path": pl.Utf8,
}

SAMPLED_PACKET_BATCH_SIZE = 20_000
SAMPLED_FLOW_OUTPUT_BATCH_SIZE = 4_096
LOW_MEMORY_CHUNK_TARGET_ROWS_CAP = 100_000
SAMPLED_PACKETS_SOURCE_KIND = "sampled_packets"
CANONICAL_PACKETS_SOURCE_KIND = "canonical_packets"
SAMPLED_FLOWS_SOURCE_KIND = "sampled_flows"
BASELINE_IDENTITY_SOURCE_KIND = "baseline_identity"


@dataclass
class SampledPacketBuffer:
    """Bounded temporary packet buffer for one sampling rate."""

    columns: dict[str, list[object]]
    part_paths: list[Path]
    next_part_index: int = 1
    sampled_packet_count: int = 0
    flow_eligible_sampled_packet_count: int = 0


@dataclass(frozen=True)
class SamplingRuntimeProfile:
    """Effective runtime controls for the sampling stage."""

    requested_memory_mode: str
    effective_memory_mode: str
    total_packet_count: int
    packet_count_source: str
    rate_group_size: int
    rate_workers: int
    chunk_target_rows: int


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def validate_module_config(config: PipelineConfig) -> None:
    """Validate sampling-specific runtime options before stage cleanup."""

    _validate_quick_sample_sources(config, config.sampling.normalized_rates(), emit=False)


def run_module(config: PipelineConfig) -> tuple[Path, Path, Path]:
    """Generate sampled packet and sampled flow artefacts for each configured rate."""

    artifact_paths = build_artifact_paths(config)
    if not artifact_paths.packets.exists():
        raise FileNotFoundError(
            f"Canonical packet table is missing. Run {ModuleName.PACKET_EXTRACTION} first: {artifact_paths.packets}"
        )
    if not artifact_paths.baseline_flows.exists():
        raise FileNotFoundError(
            f"Baseline flow table is missing. Run {ModuleName.FLOW_CONSTRUCTION} first: {artifact_paths.baseline_flows}"
        )
    if not artifact_paths.sampling_plan.exists():
        raise FileNotFoundError(
            f"Sampling plan is missing. Run {ModuleName.SAMPLING_PLAN} first: {artifact_paths.sampling_plan}"
        )

    artifact_paths.processed_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.results_meta_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.sampled_packets_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.sampled_flows_dir.mkdir(parents=True, exist_ok=True)
    _remove_legacy_rate_one_outputs(config, artifact_paths.sampled_packets_dir, artifact_paths.sampled_flows_dir)

    total_packet_count, flow_eligible_packet_count, packet_count_source = _resolve_rate_one_packet_counts(
        packet_extraction_manifest_path=artifact_paths.packet_extraction_manifest,
        packets_path=artifact_paths.packets,
    )
    baseline_flow_count = _row_count(artifact_paths.baseline_flows)
    if total_packet_count == 0:
        raise ValueError("Sampling found no packets in the canonical packet table.")
    if baseline_flow_count == 0:
        raise ValueError("Sampling found no baseline flows to compare against.")

    runtime_profile = _resolve_sampling_runtime_profile(
        config=config,
        total_packet_count=total_packet_count,
        packet_count_source=packet_count_source,
    )
    normalized_rates = config.sampling.normalized_rates()
    non_baseline_rates = tuple(rate for rate in normalized_rates if rate != 1)
    quick_sample_sources = _validate_quick_sample_sources(config, normalized_rates)
    rate_groups = (
        ()
        if config.runtime.quick_sample
        else _rate_groups(
            non_baseline_rates,
            group_size=runtime_profile.rate_group_size,
        )
    )
    manifest_rows: list[dict[str, object]] = []

    with progress_bar(
        total=len(normalized_rates),
        desc=f"{config.dataset.dataset_id}: sampling",
        unit="rate",
    ) as bar:
        manifest_rows.append(
            _build_rate_one_manifest_row(
                config=config,
                packets_path=artifact_paths.packets,
                baseline_flows_path=artifact_paths.baseline_flows,
                sampled_packet_count=total_packet_count,
                flow_eligible_sampled_packet_count=flow_eligible_packet_count,
                sampled_flow_count=baseline_flow_count,
            )
        )
        bar.update(1)

        if config.runtime.quick_sample:
            packet_stats_by_rate = _materialize_quick_sampled_packets(
                config=config,
                packets_path=artifact_paths.packets,
                sampling_plan_path=artifact_paths.sampling_plan,
                sampled_packets_dir=artifact_paths.sampled_packets_dir,
                rate_chain=non_baseline_rates,
                source_rate_by_target=quick_sample_sources,
                runtime_profile=runtime_profile,
            )
            manifest_rows_for_group = _reconstruct_rate_group_sampled_flows(
                config=config,
                baseline_flows_path=artifact_paths.baseline_flows,
                sampled_packets_dir=artifact_paths.sampled_packets_dir,
                sampled_flows_dir=artifact_paths.sampled_flows_dir,
                tmp_dir=artifact_paths.tmp_dir,
                rate_group=non_baseline_rates,
                packet_stats_by_rate=packet_stats_by_rate,
                runtime_profile=runtime_profile,
            )
            manifest_rows.extend(manifest_rows_for_group)
            if runtime_profile.effective_memory_mode == "low_memory":
                gc.collect()
            bar.update(len(non_baseline_rates))
        else:
            for rate_group in rate_groups:
                _materialize_rate_group(
                    config=config,
                    packets_path=artifact_paths.packets,
                    baseline_flows_path=artifact_paths.baseline_flows,
                    sampling_plan_path=artifact_paths.sampling_plan,
                    sampled_packets_dir=artifact_paths.sampled_packets_dir,
                    sampled_flows_dir=artifact_paths.sampled_flows_dir,
                    tmp_dir=artifact_paths.tmp_dir,
                    rate_group=rate_group,
                    manifest_rows=manifest_rows,
                    runtime_profile=runtime_profile,
                )
                bar.update(len(rate_group))

    pl.DataFrame(manifest_rows, schema=SAMPLING_MANIFEST_SCHEMA, orient="row").sort("sampling_rate").write_parquet(
        artifact_paths.sampling_manifest
    )
    return artifact_paths.sampled_packets_dir, artifact_paths.sampled_flows_dir, artifact_paths.sampling_manifest


def _build_rate_one_manifest_row(
    *,
    config: PipelineConfig,
    packets_path: Path,
    baseline_flows_path: Path,
    sampled_packet_count: int,
    flow_eligible_sampled_packet_count: int,
    sampled_flow_count: int,
) -> dict[str, object]:
    return {
        "dataset_id": config.dataset.dataset_id,
        "sampling_rate": 1,
        "sampling_method": config.sampling.method.value,
        "quota_rounding": config.sampling.quota_rounding.value,
        "selector": config.sampling.selector.value,
        "sampled_packet_count": sampled_packet_count,
        "flow_eligible_sampled_packet_count": flow_eligible_sampled_packet_count,
        "sampled_flow_count": sampled_flow_count,
        "sampled_packets_source_kind": CANONICAL_PACKETS_SOURCE_KIND,
        "sampled_packets_path": str(packets_path),
        "sampled_flows_source_kind": BASELINE_IDENTITY_SOURCE_KIND,
        "sampled_flows_path": str(baseline_flows_path),
    }


def _remove_legacy_rate_one_outputs(config: PipelineConfig, sampled_packets_dir: Path, sampled_flows_dir: Path) -> None:
    removed_paths: list[str] = []
    for path in (
        _resolve_sampled_packets_path(config, sampled_packets_dir, 1),
        _resolve_sampled_flows_path(config, sampled_flows_dir, 1),
    ):
        if path.exists():
            path.unlink()
            removed_paths.append(str(path))
    if removed_paths:
        emit_runtime_event(
            f"[dataset {config.dataset.dataset_id}] removed stale legacy 1x sampled artefacts: "
            + ", ".join(removed_paths)
        )


def _resolve_rate_one_packet_counts(
    *,
    packet_extraction_manifest_path: Path,
    packets_path: Path,
) -> tuple[int, int, str]:
    manifest_source = _packet_extraction_manifest_counts(packet_extraction_manifest_path)
    if manifest_source is not None:
        return (
            manifest_source["total_packets"],
            manifest_source["flow_eligible_packets"],
            "packet_extraction_manifest.total_packets",
        )

    total_packets, flow_eligible_packets = _canonical_packet_count_summary(packets_path)
    return total_packets, flow_eligible_packets, "canonical_packets.row_count"


def _packet_extraction_manifest_counts(path: Path) -> dict[str, int] | None:
    if not path.exists():
        return None
    try:
        frame = pl.read_parquet(path)
    except Exception:
        return None
    if frame.is_empty():
        return None
    row = frame.row(0, named=True)
    total_packets = row.get("total_packets")
    flow_eligible_packets = row.get("flow_eligible_packets")
    if total_packets is None or flow_eligible_packets is None:
        return None
    return {
        "total_packets": int(total_packets),
        "flow_eligible_packets": int(flow_eligible_packets),
    }


def _canonical_packet_count_summary(packets_path: Path) -> tuple[int, int]:
    summary = (
        pl.scan_parquet(packets_path)
        .select(
            pl.len().cast(pl.Int64).alias("total_packets"),
            pl.col("flow_eligible").sum().cast(pl.Int64).alias("flow_eligible_packets"),
        )
        .collect()
        .row(0, named=True)
    )
    return int(summary["total_packets"]), int(summary["flow_eligible_packets"])


def _resolve_sampling_runtime_profile(
    *,
    config: PipelineConfig,
    total_packet_count: int,
    packet_count_source: str,
) -> SamplingRuntimeProfile:
    requested_memory_mode = config.runtime.sampling_memory_mode.value
    effective_memory_mode = "standard"
    if requested_memory_mode == "low_memory":
        effective_memory_mode = "low_memory"
    elif (
        requested_memory_mode == "auto"
        and total_packet_count >= config.runtime.sampling_auto_low_memory_packet_threshold
    ):
        effective_memory_mode = "low_memory"

    rate_group_size = config.runtime.rate_group_size
    rate_workers = config.runtime.rate_workers
    chunk_target_rows = config.runtime.chunk_target_rows
    if effective_memory_mode == "low_memory":
        rate_group_size = 1
        rate_workers = 1
        chunk_target_rows = min(config.runtime.chunk_target_rows, LOW_MEMORY_CHUNK_TARGET_ROWS_CAP)
        emit_runtime_event(
            f"[dataset {config.dataset.dataset_id}] sampling low-memory mode active "
            f"(requested={requested_memory_mode}, packets={total_packet_count} via {packet_count_source}, "
            f"rate_group_size={rate_group_size}, rate_workers={rate_workers}, "
            f"chunk_target_rows={chunk_target_rows})"
        )

    return SamplingRuntimeProfile(
        requested_memory_mode=requested_memory_mode,
        effective_memory_mode=effective_memory_mode,
        total_packet_count=total_packet_count,
        packet_count_source=packet_count_source,
        rate_group_size=rate_group_size,
        rate_workers=rate_workers,
        chunk_target_rows=chunk_target_rows,
    )


def _materialize_rate_group(
    *,
    config: PipelineConfig,
    packets_path: Path,
    baseline_flows_path: Path,
    sampling_plan_path: Path,
    sampled_packets_dir: Path,
    sampled_flows_dir: Path,
    tmp_dir: Path,
    rate_group: tuple[int, ...],
    manifest_rows: list[dict[str, object]],
    runtime_profile: SamplingRuntimeProfile,
) -> None:
    if not rate_group:
        return

    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] sampling rate-group {', '.join(f'1:{rate}' for rate in rate_group)} starting"
    )
    group_started_at = perf_counter()
    rate_group_metadata = _load_sampling_plan_metadata(
        sampling_plan_path=sampling_plan_path,
        rates=rate_group,
    )
    packet_stats_by_rate = _materialize_sampled_packets_for_rate_group(
        config=config,
        packets_path=packets_path,
        sampled_packets_dir=sampled_packets_dir,
        rate_group=rate_group,
        rate_group_metadata=rate_group_metadata,
        runtime_profile=runtime_profile,
    )
    manifest_rows_for_group = _reconstruct_rate_group_sampled_flows(
        config=config,
        baseline_flows_path=baseline_flows_path,
        sampled_packets_dir=sampled_packets_dir,
        sampled_flows_dir=sampled_flows_dir,
        tmp_dir=tmp_dir,
        rate_group=rate_group,
        packet_stats_by_rate=packet_stats_by_rate,
        runtime_profile=runtime_profile,
    )
    if runtime_profile.effective_memory_mode == "low_memory":
        gc.collect()

    for manifest_row in manifest_rows_for_group:
        manifest_rows.append(manifest_row)
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] sampling rate-group completed in "
        f"{format_elapsed(perf_counter() - group_started_at)}"
    )


def _load_sampling_plan_metadata(
    *,
    sampling_plan_path: Path,
    rates: tuple[int, ...],
) -> dict[int, dict[str, int]]:
    plan_rows = (
        pl.read_parquet(sampling_plan_path)
        .filter(pl.col("sampling_rate").is_in(list(rates)))
        .sort("sampling_rate")
    )
    metadata_by_rate: dict[int, dict[str, int]] = {}
    for row in plan_rows.iter_rows(named=True):
        metadata_by_rate[int(row["sampling_rate"])] = {
            "first_selected_packet_index": int(row["first_selected_packet_index"]),
            "selection_stride": int(row["selection_stride"]),
        }
    missing_rates = [rate for rate in rates if rate not in metadata_by_rate]
    if missing_rates:
        missing = ", ".join(f"1:{rate}" for rate in missing_rates)
        raise ValueError(f"Sampling plan is missing metadata for rate(s): {missing}")
    return metadata_by_rate


def _validate_quick_sample_sources(
    config: PipelineConfig,
    normalized_rates: tuple[int, ...],
    *,
    emit: bool = True,
) -> dict[int, int]:
    """Return target-rate to source-rate mapping for nested quick sampling."""

    if not config.runtime.quick_sample:
        return {}

    if config.sampling.method.value != "global_systematic":
        raise ValueError("runtime.quick_sample requires sampling.method = global_systematic.")
    if config.sampling.selector.value != "first_packet_in_block":
        raise ValueError("runtime.quick_sample requires sampling.selector = first_packet_in_block.")
    if config.sampling.quota_rounding.value != "not_applicable":
        raise ValueError("runtime.quick_sample requires sampling.quota_rounding = not_applicable.")

    target_rates = tuple(rate for rate in normalized_rates if rate != 1)
    if not target_rates:
        if emit:
            emit_runtime_event(
                f"[dataset {config.dataset.dataset_id}] quick-sample enabled with no non-baseline rates"
            )
        return {}
    if target_rates != tuple(sorted(target_rates)):
        raise ValueError(
            "runtime.quick_sample requires sampling.rates to be listed in strictly increasing nested order."
        )

    source_rate_by_target: dict[int, int] = {}
    source_rate = 1
    for target_rate in target_rates:
        if target_rate <= source_rate:
            raise ValueError(
                "runtime.quick_sample requires each target sampling rate to be larger than its source rate."
            )
        if target_rate % source_rate != 0:
            raise ValueError(
                "runtime.quick_sample requires each target rate to be an integer multiple of the previous rate. "
                f"Rate 1:{target_rate} cannot be derived from 1:{source_rate}."
            )
        source_rate_by_target[target_rate] = source_rate
        source_rate = target_rate

    if emit:
        emit_runtime_event(
            f"[dataset {config.dataset.dataset_id}] quick-sample enabled for nested rates "
            + ", ".join(f"1:{source}->1:{target}" for target, source in source_rate_by_target.items())
        )
    return source_rate_by_target


def _materialize_quick_sampled_packets(
    *,
    config: PipelineConfig,
    packets_path: Path,
    sampling_plan_path: Path,
    sampled_packets_dir: Path,
    rate_chain: tuple[int, ...],
    source_rate_by_target: dict[int, int],
    runtime_profile: SamplingRuntimeProfile,
) -> dict[int, SampledPacketBuffer]:
    if not rate_chain:
        return {}

    rate_metadata = _load_sampling_plan_metadata(
        sampling_plan_path=sampling_plan_path,
        rates=rate_chain,
    )
    first_rate = rate_chain[0]
    if source_rate_by_target.get(first_rate) != 1:
        raise ValueError("runtime.quick_sample expected the first target rate to derive from 1:1.")

    packet_stats_by_rate = _materialize_sampled_packets_for_rate_group(
        config=config,
        packets_path=packets_path,
        sampled_packets_dir=sampled_packets_dir,
        rate_group=(first_rate,),
        rate_group_metadata={first_rate: rate_metadata[first_rate]},
        runtime_profile=runtime_profile,
    )
    for target_rate in rate_chain[1:]:
        source_rate = source_rate_by_target[target_rate]
        source_stats = packet_stats_by_rate[source_rate]
        packet_stats_by_rate[target_rate] = _materialize_quick_sampled_packets_from_source(
            config=config,
            source_packets_path=_resolve_sampled_packets_path(config, sampled_packets_dir, source_rate),
            sampled_packets_dir=sampled_packets_dir,
            source_rate=source_rate,
            target_rate=target_rate,
            target_rate_metadata=rate_metadata[target_rate],
            source_packet_count=source_stats.sampled_packet_count,
            runtime_profile=runtime_profile,
        )
    return packet_stats_by_rate


def _materialize_quick_sampled_packets_from_source(
    *,
    config: PipelineConfig,
    source_packets_path: Path,
    sampled_packets_dir: Path,
    source_rate: int,
    target_rate: int,
    target_rate_metadata: dict[str, int],
    source_packet_count: int,
    runtime_profile: SamplingRuntimeProfile,
) -> SampledPacketBuffer:
    if not source_packets_path.exists():
        raise FileNotFoundError(
            f"Quick-sample source packet table is missing for 1:{source_rate}: {source_packets_path}"
        )
    if target_rate % source_rate != 0:
        raise ValueError(f"Cannot quick-sample 1:{target_rate} from non-dividing source 1:{source_rate}.")

    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] quick-sample deriving 1:{target_rate} from 1:{source_rate}"
    )
    buffer = SampledPacketBuffer(columns=_empty_sampled_packet_columns(), part_paths=[])
    with progress_bar(
        total=max(source_packet_count, 1),
        desc=f"{config.dataset.dataset_id}: {source_rate}x -> {target_rate}x quick sample",
        unit="packet",
        leave=False,
    ) as bar:
        for batch in _iter_canonical_packet_batches(
            packets_path=source_packets_path,
            runtime_profile=runtime_profile,
        ):
            for row in batch.iter_rows(named=True):
                packet_index = int(row["packet_index"])
                if _is_selected_packet_index(
                    packet_index=packet_index,
                    first_selected_packet_index=target_rate_metadata["first_selected_packet_index"],
                    selection_stride=target_rate_metadata["selection_stride"],
                ):
                    _append_sampled_packet_row(
                        buffer=buffer,
                        row=row,
                        rate=target_rate,
                        config=config,
                    )
                    if len(buffer.columns["packet_index"]) >= SAMPLED_PACKET_BATCH_SIZE:
                        _flush_sampled_packet_buffer(
                            buffer=buffer,
                            output_dir=sampled_packets_dir / f"{target_rate:06d}x_parts",
                            dataset_id=config.dataset.dataset_id,
                            rate=target_rate,
                        )
                bar.update(1)

    _flush_sampled_packet_buffer(
        buffer=buffer,
        output_dir=sampled_packets_dir / f"{target_rate:06d}x_parts",
        dataset_id=config.dataset.dataset_id,
        rate=target_rate,
    )
    output_path = _resolve_sampled_packets_path(config, sampled_packets_dir, target_rate)
    stream_copy_parquet_parts(
        input_paths=tuple(buffer.part_paths),
        output_path=output_path,
        empty_frame_factory=_empty_sampled_packet_frame,
    )
    shutil.rmtree(sampled_packets_dir / f"{target_rate:06d}x_parts", ignore_errors=True)
    return buffer


def _materialize_sampled_packets_for_rate_group(
    *,
    config: PipelineConfig,
    packets_path: Path,
    sampled_packets_dir: Path,
    rate_group: tuple[int, ...],
    rate_group_metadata: dict[int, dict[str, int]],
    runtime_profile: SamplingRuntimeProfile,
) -> dict[int, SampledPacketBuffer]:
    buffers = {
        rate: SampledPacketBuffer(columns=_empty_sampled_packet_columns(), part_paths=[])
        for rate in rate_group
    }
    total_rows = runtime_profile.total_packet_count

    with progress_bar(
        total=max(total_rows, 1),
        desc=f"{config.dataset.dataset_id}: sampled packet fanout",
        unit="packet",
        leave=False,
    ) as bar:
        for batch in _iter_canonical_packet_batches(
            packets_path=packets_path,
            runtime_profile=runtime_profile,
        ):
            for row in batch.iter_rows(named=True):
                packet_index = int(row["packet_index"])
                for rate in rate_group:
                    metadata = rate_group_metadata[rate]
                    if not _is_selected_packet_index(
                        packet_index=packet_index,
                        first_selected_packet_index=metadata["first_selected_packet_index"],
                        selection_stride=metadata["selection_stride"],
                    ):
                        continue
                    _append_sampled_packet_row(
                        buffer=buffers[rate],
                        row=row,
                        rate=rate,
                        config=config,
                    )
                    if len(buffers[rate].columns["packet_index"]) >= SAMPLED_PACKET_BATCH_SIZE:
                        _flush_sampled_packet_buffer(
                            buffer=buffers[rate],
                            output_dir=sampled_packets_dir / f"{rate:06d}x_parts",
                            dataset_id=config.dataset.dataset_id,
                            rate=rate,
                        )
                bar.update(1)

    for rate in rate_group:
        _flush_sampled_packet_buffer(
            buffer=buffers[rate],
            output_dir=sampled_packets_dir / f"{rate:06d}x_parts",
            dataset_id=config.dataset.dataset_id,
            rate=rate,
        )
        output_path = _resolve_sampled_packets_path(config, sampled_packets_dir, rate)
        stream_copy_parquet_parts(
            input_paths=tuple(buffers[rate].part_paths),
            output_path=output_path,
            empty_frame_factory=_empty_sampled_packet_frame,
        )
        shutil.rmtree(sampled_packets_dir / f"{rate:06d}x_parts", ignore_errors=True)
    return buffers


def _iter_canonical_packet_batches(
    *,
    packets_path: Path,
    runtime_profile: SamplingRuntimeProfile,
) -> Iterator[pl.DataFrame]:
    """Yield bounded canonical packet batches for sampled-packet fanout."""

    chunk_size = max(runtime_profile.chunk_target_rows, 1)
    if runtime_profile.effective_memory_mode == "low_memory":
        import pyarrow.parquet as pq

        parquet_file = pq.ParquetFile(packets_path)
        for record_batch in parquet_file.iter_batches(
            batch_size=chunk_size,
            columns=list(CANONICAL_PACKET_COLUMNS_FOR_SAMPLING),
        ):
            if record_batch.num_rows == 0:
                continue
            yield pl.from_arrow(record_batch).select(*CANONICAL_PACKET_COLUMNS_FOR_SAMPLING)
        return

    yield from (
        pl.scan_parquet(packets_path)
        .select(*CANONICAL_PACKET_COLUMNS_FOR_SAMPLING)
        .collect_batches(chunk_size=chunk_size)
    )


def _is_selected_packet_index(
    *,
    packet_index: int,
    first_selected_packet_index: int,
    selection_stride: int,
) -> bool:
    if selection_stride <= 1:
        return True
    if packet_index < first_selected_packet_index:
        return False
    return (packet_index - first_selected_packet_index) % selection_stride == 0


def _append_sampled_packet_row(
    *,
    buffer: SampledPacketBuffer,
    row: dict[str, object],
    rate: int,
    config: PipelineConfig,
) -> None:
    buffer.columns["dataset_id"].append(config.dataset.dataset_id)
    buffer.columns["sampling_rate"].append(rate)
    buffer.columns["sampling_method"].append(config.sampling.method.value)
    buffer.columns["quota_rounding"].append(config.sampling.quota_rounding.value)
    buffer.columns["selector"].append(config.sampling.selector.value)
    for column_name in (
        "source_discovery_index",
        "source_member_index",
        "source_file",
        "packet_index",
        "source_packet_index",
        "timestamp_us",
        "timestamp",
        "captured_len",
        "wire_len",
        "protocol",
        "src_ip",
        "dst_ip",
        "src_port",
        "dst_port",
        "tcp_flags",
        "flow_eligible",
        "flow_ineligible_reason",
    ):
        buffer.columns[column_name].append(row[column_name])
    buffer.sampled_packet_count += 1
    buffer.flow_eligible_sampled_packet_count += int(bool(row["flow_eligible"]))


def _flush_sampled_packet_buffer(
    *,
    buffer: SampledPacketBuffer,
    output_dir: Path,
    dataset_id: str,
    rate: int,
) -> None:
    batch_size = len(buffer.columns["packet_index"])
    if batch_size == 0:
        return

    output_dir.mkdir(parents=True, exist_ok=True)
    part_path = output_dir / f"{dataset_id}_{rate}x_sampled_packets_part_{buffer.next_part_index:06d}.parquet"
    _build_sampled_packet_frame(buffer.columns).write_parquet(part_path)
    buffer.part_paths.append(part_path)
    buffer.next_part_index += 1
    buffer.columns = _empty_sampled_packet_columns()


def _reconstruct_rate_group_sampled_flows(
    *,
    config: PipelineConfig,
    baseline_flows_path: Path,
    sampled_packets_dir: Path,
    sampled_flows_dir: Path,
    tmp_dir: Path,
    rate_group: tuple[int, ...],
    packet_stats_by_rate: dict[int, SampledPacketBuffer],
    runtime_profile: SamplingRuntimeProfile,
) -> tuple[dict[str, object], ...]:
    if not rate_group:
        return ()

    worker_count = max(
        1,
        min(
            config.runtime.workers,
            runtime_profile.rate_workers,
            len(rate_group),
        ),
    )
    if worker_count <= 1:
        return tuple(
            _reconstruct_sampled_flows_for_rate(
                config=config,
                baseline_flows_path=baseline_flows_path,
                sampled_packets_path=_resolve_sampled_packets_path(config, sampled_packets_dir, rate),
                sampled_flows_path=_resolve_sampled_flows_path(config, sampled_flows_dir, rate),
                tmp_dir=tmp_dir,
                rate=rate,
                packet_stats=packet_stats_by_rate[rate],
            )
            for rate in rate_group
        )

    future_rows: list[dict[str, object]] = []
    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        futures = {
            executor.submit(
                _reconstruct_sampled_flows_for_rate,
                config=config,
                baseline_flows_path=baseline_flows_path,
                sampled_packets_path=_resolve_sampled_packets_path(config, sampled_packets_dir, rate),
                sampled_flows_path=_resolve_sampled_flows_path(config, sampled_flows_dir, rate),
                tmp_dir=tmp_dir,
                rate=rate,
                packet_stats=packet_stats_by_rate[rate],
            ): rate
            for rate in rate_group
        }
        for future in as_completed(futures):
            future_rows.append(future.result())
    return tuple(sorted(future_rows, key=lambda row: int(row["sampling_rate"])))


def _reconstruct_sampled_flows_for_rate(
    *,
    config: PipelineConfig,
    baseline_flows_path: Path,
    sampled_packets_path: Path,
    sampled_flows_path: Path,
    tmp_dir: Path,
    rate: int,
    packet_stats: SampledPacketBuffer,
) -> dict[str, object]:
    emit_runtime_event(f"[dataset {config.dataset.dataset_id}] sampled flow reconstruction 1:{rate} starting")
    started_at = perf_counter()
    partition_root = tmp_dir / f"sampling_{rate:06d}x" / "flow_partitions"
    flow_parts_dir = tmp_dir / f"sampling_{rate:06d}x" / "flow_parts"
    shutil.rmtree(partition_root, ignore_errors=True)
    shutil.rmtree(flow_parts_dir, ignore_errors=True)
    partition_paths = _partition_eligible_packets(
        packet_paths=(sampled_packets_path,),
        config=config,
        partition_root=partition_root,
        progress_desc=f"{config.dataset.dataset_id}: {rate}x flow partitioning",
    )
    if partition_paths:
        flow_part_paths = _build_flow_parts_from_partitions(
            partition_paths=partition_paths,
            config=config,
            flow_parts_dir=flow_parts_dir,
            progress_desc=f"{config.dataset.dataset_id}: {rate}x flow reconstruction",
        )
        _assemble_sampled_flows(
            flow_part_paths=flow_part_paths,
            output_path=sampled_flows_path,
            config=config,
            rate=rate,
        )
    else:
        _empty_sampled_flow_frame().write_parquet(sampled_flows_path)
    shutil.rmtree(partition_root, ignore_errors=True)
    shutil.rmtree(flow_parts_dir, ignore_errors=True)

    sampled_flow_count = _row_count(sampled_flows_path)
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] sampled flow reconstruction 1:{rate} completed in "
        f"{format_elapsed(perf_counter() - started_at)}"
    )
    return {
        "dataset_id": config.dataset.dataset_id,
        "sampling_rate": rate,
        "sampling_method": config.sampling.method.value,
        "quota_rounding": config.sampling.quota_rounding.value,
        "selector": config.sampling.selector.value,
        "sampled_packet_count": packet_stats.sampled_packet_count,
        "flow_eligible_sampled_packet_count": packet_stats.flow_eligible_sampled_packet_count,
        "sampled_flow_count": sampled_flow_count,
        "sampled_packets_source_kind": SAMPLED_PACKETS_SOURCE_KIND,
        "sampled_packets_path": str(sampled_packets_path),
        "sampled_flows_source_kind": SAMPLED_FLOWS_SOURCE_KIND,
        "sampled_flows_path": str(sampled_flows_path),
    }

def _assemble_sampled_flows(
    *,
    flow_part_paths: tuple[Path, ...],
    output_path: Path,
    config: PipelineConfig,
    rate: int,
) -> None:
    if not flow_part_paths:
        _empty_sampled_flow_frame().write_parquet(output_path)
        return

    def _merged_flow_frames():
        import heapq

        heap: list[tuple[tuple[object, ...], int, dict[str, object], object]] = []
        for stream_index, flow_part_path in enumerate(flow_part_paths):
            row_iterator = _iter_sorted_flow_rows(flow_part_path)
            first_row = next(row_iterator, None)
            if first_row is None:
                continue
            heapq.heappush(
                heap,
                (_flow_sort_key(first_row, config), stream_index, first_row, row_iterator),
            )

        sampled_flow_ordinal = 0
        batch_rows: list[dict[str, object]] = []
        while heap:
            _, stream_index, row, row_iterator = heapq.heappop(heap)
            sampled_flow_ordinal += 1
            batch_rows.append(
                _sampled_flow_output_row(
                    row=row,
                    dataset_id=config.dataset.dataset_id,
                    rate=rate,
                    config=config,
                    sampled_flow_ordinal=sampled_flow_ordinal,
                )
            )
            if len(batch_rows) >= SAMPLED_FLOW_OUTPUT_BATCH_SIZE:
                yield _sampled_flow_output_frame(batch_rows)
                batch_rows = []

            next_row = next(row_iterator, None)
            if next_row is not None:
                heapq.heappush(
                    heap,
                    (_flow_sort_key(next_row, config), stream_index, next_row, row_iterator),
                )

        if batch_rows:
            yield _sampled_flow_output_frame(batch_rows)

    stream_write_parquet_frames(
        output_path=output_path,
        frames=_merged_flow_frames(),
        empty_frame_factory=_empty_sampled_flow_frame,
    )


def _sampled_flow_output_row(
    *,
    row: dict[str, object],
    dataset_id: str,
    rate: int,
    config: PipelineConfig,
    sampled_flow_ordinal: int,
) -> dict[str, object]:
    packet_count = int(row["packet_count"])
    byte_count = int(row["byte_count"])
    estimated_packet_count = packet_count * rate
    estimated_byte_count = byte_count * rate
    duration_seconds = float(row["duration_seconds"])
    packet_rate = None
    byte_rate = None
    if duration_seconds > 0:
        packet_rate = estimated_packet_count / duration_seconds
        byte_rate = estimated_byte_count / duration_seconds

    return {
        "dataset_id": dataset_id,
        "sampling_rate": rate,
        "sampling_method": config.sampling.method.value,
        "quota_rounding": config.sampling.quota_rounding.value,
        "selector": config.sampling.selector.value,
        "sampled_flow_id": f"{dataset_id}-{rate}x-sampled-flow-{sampled_flow_ordinal:06d}",
        "src_ip": row["src_ip"],
        "dst_ip": row["dst_ip"],
        "src_port": row["src_port"],
        "dst_port": row["dst_port"],
        "protocol": row["protocol"],
        "flow_sequence": row["flow_sequence"],
        "start_timestamp_us": row["start_timestamp_us"],
        "end_timestamp_us": row["end_timestamp_us"],
        "start_ts": row["start_ts"],
        "end_ts": row["end_ts"],
        "start_packet_index": row["start_packet_index"],
        "end_packet_index": row["end_packet_index"],
        "duration_seconds": duration_seconds,
        "sampled_packet_count": packet_count,
        "sampled_byte_count": byte_count,
        "estimated_packet_count": estimated_packet_count,
        "estimated_byte_count": estimated_byte_count,
        "sending_rate_packets_per_second": packet_rate,
        "sending_rate_bytes_per_second": byte_rate,
        "size_basis": row["size_basis"],
        "byte_basis": row["byte_basis"],
    }


def _sampled_flow_output_frame(rows: list[dict[str, object]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=SAMPLED_FLOW_SCHEMA, orient="row").select(*SAMPLED_FLOW_COLUMNS)


def _build_sampled_packet_frame(columns: dict[str, list[object]]) -> pl.DataFrame:
    return pl.DataFrame(columns, schema=SAMPLED_PACKET_SCHEMA).select(*SAMPLED_PACKET_COLUMNS)


def _empty_sampled_packet_columns() -> dict[str, list[object]]:
    return {column_name: [] for column_name in SAMPLED_PACKET_SCHEMA}


def _empty_sampled_packet_frame() -> pl.DataFrame:
    return pl.DataFrame(schema=SAMPLED_PACKET_SCHEMA).select(*SAMPLED_PACKET_COLUMNS)


def _empty_sampled_flow_frame() -> pl.DataFrame:
    return pl.DataFrame(schema=SAMPLED_FLOW_SCHEMA).select(*SAMPLED_FLOW_COLUMNS)


def _resolve_sampled_packets_path(config: PipelineConfig, sampled_packets_dir: Path, rate: int) -> Path:
    timeout_seconds = config.methodology.inactivity_timeout_seconds
    return sampled_packets_dir / f"{config.dataset.dataset_id}_{timeout_seconds}s_{rate}x_sampled_packets.parquet"


def _resolve_sampled_flows_path(config: PipelineConfig, sampled_flows_dir: Path, rate: int) -> Path:
    timeout_seconds = config.methodology.inactivity_timeout_seconds
    return sampled_flows_dir / f"{config.dataset.dataset_id}_{timeout_seconds}s_{rate}x_sampled_flows.parquet"


def _row_count(path: Path) -> int:
    try:
        import pyarrow.parquet as pq

        return int(pq.ParquetFile(path).metadata.num_rows)
    except Exception:
        pass
    return int(
        pl.scan_parquet(path)
        .select(pl.len().alias("row_count"))
        .collect()
        .item(0, "row_count")
    )


def _rate_groups(rates: tuple[int, ...], *, group_size: int) -> tuple[tuple[int, ...], ...]:
    if not rates:
        return ()
    return tuple(
        tuple(rates[index : index + group_size])
        for index in range(0, len(rates), max(group_size, 1))
    )
