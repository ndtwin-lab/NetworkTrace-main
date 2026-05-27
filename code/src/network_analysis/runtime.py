"""Canonical runtime and orchestration for the active pipeline-v3 layout."""

from __future__ import annotations

from datetime import datetime, timezone
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import re
import shutil
import sys
from time import perf_counter
from typing import Any, Sequence
from uuid import uuid4

import yaml

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .cli import build_parser
from .config import (
    BatchConfig,
    ConfigError,
    PipelineConfig,
    build_batch_config_from_run_config,
    build_resolved_dataset_snapshot,
)
from .dataset_registry import infer_capture_details
from .logging import emit_runtime_event, format_elapsed, progress_bar, runtime_log_sink
from .types import ModuleName

STAGE_LEDGER_SCHEMA_VERSION = 1
DEFAULT_STAGE_OUTPUT_CONTRACT_VERSION = 4
STAGE_OUTPUT_CONTRACT_VERSIONS = {
    ModuleName.PACKET_EXTRACTION: 5,
    ModuleName.FLOW_CONSTRUCTION: 5,
}
METRICS_REFRESH_UPSTREAM_STAGES = (
    ModuleName.DATASET_REGISTRY,
    ModuleName.INGEST,
    ModuleName.PACKET_EXTRACTION,
    ModuleName.FLOW_CONSTRUCTION,
    ModuleName.SAMPLING_PLAN,
    ModuleName.SAMPLING,
    ModuleName.FRAGMENT_MAPPING,
)
MIN_PROCESS_MEMORY_LIMIT_MB = 4_096


@dataclass(frozen=True)
class PlannedModule:
    """A resolved module entry in the runtime plan."""

    contract: ModuleContract
    resolved_outputs: tuple[str, ...]


@dataclass(frozen=True)
class PlannedDatasetRun:
    """A single dataset-folder analysis derived from the active runtime config."""

    dataset_name: str
    run_id: str
    source_dir: Path
    capture_files: tuple[Path, ...]
    pipeline_config: PipelineConfig


@dataclass(frozen=True)
class CleanupSummary:
    """Cleanup result for one resolved dataset run."""

    dataset_name: str
    run_id: str
    removed_paths: tuple[Path, ...]
    missing_paths: tuple[Path, ...]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _stable_hash(payload: dict[str, Any]) -> str:
    return sha256(yaml.safe_dump(payload, sort_keys=True).encode("utf-8")).hexdigest()


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.parent / f".{path.name}.{uuid4().hex}.tmp"
    temp_path.write_text(content, encoding="utf-8")
    temp_path.replace(path)


def _atomic_write_yaml(path: Path, payload: dict[str, Any]) -> None:
    _atomic_write_text(path, yaml.safe_dump(payload, sort_keys=False))


def _build_config_hash_payload(config: PipelineConfig) -> dict[str, Any]:
    return {
        "dataset_id": config.dataset.dataset_id,
        "input_dir": str(config.dataset.input_dir),
        "raw_glob": config.dataset.raw_glob,
        "staged_dir": str(config.output.staged_dir),
        "processed_dir": str(config.output.processed_dir),
        "results_meta_dir": str(config.output.results_meta_dir),
        "results_tables_dir": str(config.output.results_tables_dir),
        "results_plots_dir": str(config.output.results_plots_dir),
        "results_logs_dir": str(config.output.results_logs_dir),
        "metric_version": config.methodology.metric_version.value,
        "flow_key_fields": list(config.methodology.flow_key_fields),
        "inactivity_timeout_seconds": config.methodology.inactivity_timeout_seconds,
        "duration_cohort_split_seconds": config.methodology.duration_cohort_split_seconds,
        "size_basis": config.methodology.size_basis.value,
        "byte_basis": config.methodology.byte_basis.value,
        "sampling_rates": list(config.sampling.normalized_rates()),
        "sampling_method": config.sampling.method.value,
        "sampling_bucket_seconds": config.sampling.bucket_seconds,
        "quota_rounding": config.sampling.quota_rounding.value,
        "selector": config.sampling.selector.value,
        "workers": config.runtime.workers,
        "rate_workers": config.runtime.rate_workers,
        "partition_workers": config.runtime.partition_workers,
        "rate_group_size": config.runtime.rate_group_size,
        "chunk_target_rows": config.runtime.chunk_target_rows,
        "sampling_memory_mode": config.runtime.sampling_memory_mode.value,
        "sampling_auto_low_memory_packet_threshold": (
            config.runtime.sampling_auto_low_memory_packet_threshold
        ),
        "quick_sample": config.runtime.quick_sample,
        "enable_plots": config.runtime.enable_plots,
        "progress_bars": config.runtime.progress_bars,
        "resume": config.runtime.resume,
        "memory_budget_mb": config.runtime.memory_budget_mb,
        "polars_threads": config.runtime.polars_threads,
        "gpu_mode": config.runtime.gpu_mode.value,
        "gpu_targets": list(config.runtime.gpu_targets),
        "gpu_fallback_cpu": config.runtime.gpu_fallback_cpu,
    }


def _build_config_hash(config: PipelineConfig) -> str:
    return _stable_hash(_build_config_hash_payload(config))


def _stage_ignores_sampling_rates(stage_name: ModuleName | str) -> bool:
    try:
        module_name = stage_name if isinstance(stage_name, ModuleName) else ModuleName(str(stage_name))
    except ValueError:
        return False
    return module_name in {
        ModuleName.DATASET_REGISTRY,
        ModuleName.INGEST,
        ModuleName.PACKET_EXTRACTION,
        ModuleName.FLOW_CONSTRUCTION,
    }


def _stage_ignores_quick_sample(stage_name: ModuleName | str) -> bool:
    try:
        module_name = stage_name if isinstance(stage_name, ModuleName) else ModuleName(str(stage_name))
    except ValueError:
        return False
    return module_name in {
        ModuleName.DATASET_REGISTRY,
        ModuleName.INGEST,
        ModuleName.PACKET_EXTRACTION,
        ModuleName.FLOW_CONSTRUCTION,
        ModuleName.SAMPLING_PLAN,
    }


def _build_stage_config_hash(config: PipelineConfig, stage_name: ModuleName | str) -> str:
    payload = _build_config_hash_payload(config)
    if _stage_ignores_sampling_rates(stage_name):
        payload.pop("sampling_rates", None)
    if _stage_ignores_quick_sample(stage_name):
        payload.pop("quick_sample", None)
    return _stable_hash(payload)


def _build_source_inventory_hash(config: PipelineConfig) -> str:
    capture_files = _discover_capture_files(config.dataset.input_dir, config.dataset.raw_glob)
    return _stable_hash(
        {
            "dataset_id": config.dataset.dataset_id,
            "captures": [
                {
                    "path": str(path),
                    "size_bytes": path.stat().st_size,
                    "mtime_ns": path.stat().st_mtime_ns,
                }
                for path in capture_files
            ],
        }
    )


def _build_root_dependency_fingerprint(config_hash: str, source_inventory_hash: str) -> str:
    return _stable_hash(
        {
            "config_hash": config_hash,
            "source_inventory_hash": source_inventory_hash,
        }
    )


def _stage_output_contract_version(stage_name: ModuleName | str) -> int:
    try:
        module_name = stage_name if isinstance(stage_name, ModuleName) else ModuleName(str(stage_name))
    except ValueError:
        return DEFAULT_STAGE_OUTPUT_CONTRACT_VERSION
    return STAGE_OUTPUT_CONTRACT_VERSIONS.get(module_name, DEFAULT_STAGE_OUTPUT_CONTRACT_VERSION)


def _resolve_stage_output_paths(module_name: ModuleName, artifact_paths) -> tuple[Path, ...]:
    if module_name == ModuleName.DATASET_REGISTRY:
        return (artifact_paths.dataset_registry,)
    if module_name == ModuleName.INGEST:
        return (artifact_paths.staged_dir, artifact_paths.ingest_manifest)
    if module_name == ModuleName.PACKET_EXTRACTION:
        return (artifact_paths.packets, artifact_paths.packet_seconds, artifact_paths.packet_extraction_manifest)
    if module_name == ModuleName.FLOW_CONSTRUCTION:
        return (artifact_paths.baseline_flows,)
    if module_name == ModuleName.SAMPLING_PLAN:
        return (artifact_paths.sampling_plan,)
    if module_name == ModuleName.SAMPLING:
        return (
            artifact_paths.sampled_packets_dir,
            artifact_paths.sampled_flows_dir,
            artifact_paths.sampling_manifest,
        )
    if module_name == ModuleName.FRAGMENT_MAPPING:
        return (artifact_paths.flow_fragment_mapping,)
    if module_name == ModuleName.METRICS:
        return (
            artifact_paths.ground_truth_overview,
            artifact_paths.complete_flow_coverage,
            artifact_paths.coverage_summary,
            artifact_paths.sampled_fragment_metrics,
            artifact_paths.metric_summary,
            artifact_paths.flow_analysis_values_txt,
        )
    if module_name == ModuleName.PLOT_QUERY:
        return (artifact_paths.plot_query_dir,)
    if module_name == ModuleName.PLOTTING:
        return (artifact_paths.plots_dir,)
    raise ValueError(f"Unsupported module for runtime output resolution: {module_name}")


def _cleanup_stage_outputs(paths: tuple[Path, ...]) -> None:
    for path in sorted(paths, key=lambda candidate: len(candidate.parts), reverse=True):
        if not path.exists():
            continue
        if path.is_dir():
            shutil.rmtree(path)
        else:
            path.unlink()


def _should_preserve_same_contract_stage_outputs(
    *,
    stage_name: str,
    stage_entry: dict[str, Any] | None,
    config_hash: str,
    dependency_fingerprint: str,
    output_contract_version: int,
) -> bool:
    if stage_name != ModuleName.METRICS.value:
        return False
    if not stage_entry or stage_entry.get("status") not in {"started", "failed", "completed"}:
        return False
    return (
        stage_entry.get("config_hash") == config_hash
        and stage_entry.get("dependency_fingerprint") == dependency_fingerprint
        and stage_entry.get("output_contract_version") == output_contract_version
    )


def _cleanup_cache_targets(paths: tuple[Path, ...]) -> None:
    _cleanup_stage_outputs(paths)
    for path in sorted({candidate.parent for candidate in paths}, key=lambda candidate: len(candidate.parts), reverse=True):
        _prune_empty_directory(path)

def _cleanup_temporary_workspace(tmp_dir: Path) -> bool:
    if not tmp_dir.exists():
        return False
    _cleanup_cache_targets((tmp_dir,))
    return True


def _directory_output_summary(path: Path) -> dict[str, Any]:
    members = [
        {
            "relative_path": str(member.relative_to(path)),
            "size_bytes": member.stat().st_size,
        }
        for member in sorted((candidate for candidate in path.rglob("*") if candidate.is_file()))
    ]
    return {
        "path": str(path),
        "kind": "directory",
        "exists": True,
        "file_count": len(members),
        "size_bytes": sum(member["size_bytes"] for member in members),
        "members": members,
    }


def _parquet_summary(path: Path) -> dict[str, Any]:
    try:
        import pyarrow.parquet as pq

        parquet_file = pq.ParquetFile(path)
        metadata = parquet_file.metadata
        return {
            "schema": sorted(parquet_file.schema_arrow.names),
            "row_count": int(metadata.num_rows),
            "row_group_count": int(metadata.num_row_groups),
        }
    except Exception:
        pass

    try:
        import polars as pl

        return {
            "schema": sorted(pl.read_parquet_schema(path).keys()),
            "row_count": None,
            "row_group_count": None,
        }
    except Exception:
        return {
            "schema": None,
            "row_count": None,
            "row_group_count": None,
        }


def _file_output_summary(path: Path) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "path": str(path),
        "kind": "file",
        "exists": True,
        "size_bytes": path.stat().st_size,
    }
    if path.suffix == ".parquet":
        summary.update(_parquet_summary(path))
    return summary


def _summarize_output_path(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"path": str(path), "exists": False}
    if path.is_dir():
        return _directory_output_summary(path)
    return _file_output_summary(path)


def _collect_stage_output_summary(paths: tuple[Path, ...]) -> list[dict[str, Any]]:
    return [_summarize_output_path(path) for path in paths]


def _outputs_are_resumable(paths: tuple[Path, ...]) -> bool:
    for path in paths:
        summary = _summarize_output_path(path)
        if not summary.get("exists", False):
            return False
        if summary["kind"] == "directory" and summary.get("file_count", 0) == 0:
            return False
        if not _integrity_check(path):
            return False
    return True


def _integrity_check(path: Path) -> bool:
    if not path.exists():
        return False
    if path.is_dir():
        files = [candidate for candidate in path.rglob("*") if candidate.is_file()]
        if not files:
            return False
        return all(_integrity_check(file_path) for file_path in files)
    if path.stat().st_size == 0:
        return False
    if path.suffix == ".parquet":
        try:
            import pyarrow.parquet as pq

            pq.ParquetFile(path).metadata
            return True
        except Exception:
            try:
                import polars as pl

                pl.read_parquet_schema(path)
                return True
            except Exception:
                return False
    return True


def _prepare_runtime_environment(config: PipelineConfig) -> tuple[tuple[str, ...], tuple[int, int] | None]:
    if config.runtime.workers > 1 and config.runtime.memory_budget_mb is None:
        raise ConfigError("runtime.memory_budget_mb must be set when runtime.workers > 1.")

    notes = [
        f"[runtime] memory budget MiB -> {config.runtime.memory_budget_mb}",
        f"[runtime] polars threads -> {config.runtime.polars_threads}",
    ]
    os.environ["NETWORK_ANALYSIS_PROGRESS"] = "1" if config.runtime.progress_bars else "0"
    notes.append(f"[runtime] progress bars -> {config.runtime.progress_bars}")
    if config.runtime.polars_threads is not None:
        os.environ["POLARS_MAX_THREADS"] = str(config.runtime.polars_threads)
        if "polars" in sys.modules:
            notes.append(
                "[runtime] polars was already imported before runtime setup; thread-pool changes are best effort"
            )
    previous_address_space_limit = None
    if config.runtime.memory_budget_mb is not None:
        process_limit_note, previous_address_space_limit = _apply_process_memory_limit(
            config.runtime.memory_budget_mb
        )
        if process_limit_note is not None:
            notes.append(process_limit_note)
    return tuple(notes), previous_address_space_limit


def _apply_process_memory_limit(
    memory_budget_mb: int,
) -> tuple[str | None, tuple[int, int] | None]:
    if memory_budget_mb < MIN_PROCESS_MEMORY_LIMIT_MB:
        return None, None

    try:
        import resource
    except Exception:
        return None, None

    try:
        current_soft, current_hard = resource.getrlimit(resource.RLIMIT_AS)
    except Exception:
        return None, None

    requested_limit_bytes = int(memory_budget_mb * 1024 * 1024)
    effective_soft = requested_limit_bytes
    if current_hard not in (-1, resource.RLIM_INFINITY):
        effective_soft = min(effective_soft, current_hard)

    try:
        resource.setrlimit(resource.RLIMIT_AS, (effective_soft, current_hard))
    except (ValueError, OSError):
        return None, None
    return (
        f"[runtime] process address-space limit MiB -> {effective_soft // (1024 * 1024)}",
        (current_soft, current_hard),
    )


def _restore_process_memory_limit(previous_limit: tuple[int, int] | None) -> None:
    if previous_limit is None:
        return

    try:
        import resource
    except Exception:
        return

    try:
        resource.setrlimit(resource.RLIMIT_AS, previous_limit)
    except (ValueError, OSError):
        return


def _raise_if_memory_budget_exceeded(
    *,
    config: PipelineConfig,
    stage_name: str,
    peak_rss_mib: float | None,
) -> None:
    if config.runtime.memory_budget_mb is None or peak_rss_mib is None:
        return
    if peak_rss_mib <= config.runtime.memory_budget_mb:
        return
    raise MemoryError(
        f"Stage {stage_name} exceeded runtime.memory_budget_mb: "
        f"{peak_rss_mib:.2f} MiB > {config.runtime.memory_budget_mb} MiB"
    )


def _stage_fingerprint(
    *,
    config_hash: str,
    stage_name: str,
    dependency_fingerprint: str,
    output_summary: list[dict[str, Any]],
) -> str:
    return _stable_hash(
        {
            "config_hash": config_hash,
            "stage_name": stage_name,
            "dependency_fingerprint": dependency_fingerprint,
            "output_summary": output_summary,
            "output_contract_version": _stage_output_contract_version(stage_name),
        }
    )


def _load_previous_run_manifest(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except Exception:
        return None
    return loaded if isinstance(loaded, dict) else None


def _run_manifest_comparison_fields(config: PipelineConfig) -> dict[str, Any]:
    return {
        "dataset_id": config.dataset.dataset_id,
        "input_dir": str(config.dataset.input_dir),
        "raw_glob": config.dataset.raw_glob,
        "flow_key_fields": list(config.methodology.flow_key_fields),
        "inactivity_timeout_seconds": config.methodology.inactivity_timeout_seconds,
        "duration_cohort_split_seconds": config.methodology.duration_cohort_split_seconds,
        "metric_version": config.methodology.metric_version.value,
        "sampling_method": config.sampling.method.value,
        "sampling_bucket_seconds": config.sampling.bucket_seconds,
        "quota_rounding": config.sampling.quota_rounding.value,
        "selector": config.sampling.selector.value,
        "size_basis": config.methodology.size_basis.value,
        "byte_basis": config.methodology.byte_basis.value,
        "plots_enabled": config.runtime.enable_plots,
        "workers": config.runtime.workers,
        "rate_workers": config.runtime.rate_workers,
        "partition_workers": config.runtime.partition_workers,
        "rate_group_size": config.runtime.rate_group_size,
        "chunk_target_rows": config.runtime.chunk_target_rows,
        "sampling_memory_mode": config.runtime.sampling_memory_mode.value,
        "sampling_auto_low_memory_packet_threshold": (
            config.runtime.sampling_auto_low_memory_packet_threshold
        ),
        "progress_bars": config.runtime.progress_bars,
        "resume": config.runtime.resume,
        "memory_budget_mb": config.runtime.memory_budget_mb,
        "polars_threads": config.runtime.polars_threads,
        "gpu_mode": config.runtime.gpu_mode.value,
        "gpu_targets": list(config.runtime.gpu_targets),
        "gpu_fallback_cpu": config.runtime.gpu_fallback_cpu,
    }


def _previous_manifest_matches_except_sampling_rates(
    previous_run_manifest: dict[str, Any] | None,
    config: PipelineConfig,
) -> bool:
    if not previous_run_manifest:
        return False
    return all(
        previous_run_manifest.get(key) == value
        for key, value in _run_manifest_comparison_fields(config).items()
    )


def _can_migrate_sampling_rate_only_stage(
    *,
    stage_name: str,
    stage_entry: dict[str, Any] | None,
    previous_run_manifest: dict[str, Any] | None,
    config: PipelineConfig,
) -> bool:
    if not _stage_ignores_sampling_rates(stage_name):
        return False
    if not stage_entry or not previous_run_manifest:
        return False
    if not _previous_manifest_matches_except_sampling_rates(previous_run_manifest, config):
        return False
    previous_config_hash = previous_run_manifest.get("config_hash")
    return bool(previous_config_hash) and stage_entry.get("config_hash") == previous_config_hash


def _load_stage_ledger(
    *,
    dataset_id: str,
    path: Path,
    config_hash: str,
    source_inventory_hash: str,
    planned_modules: tuple[PlannedModule, ...],
    execution_mode: str,
) -> dict[str, Any]:
    if path.exists():
        try:
            loaded = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
            if isinstance(loaded, dict):
                loaded.setdefault("stages", {})
                loaded["schema_version"] = STAGE_LEDGER_SCHEMA_VERSION
                loaded["dataset_id"] = dataset_id
                loaded["config_hash"] = config_hash
                loaded["source_inventory_hash"] = source_inventory_hash
                loaded["execution_mode"] = execution_mode
                loaded["planned_modules"] = [planned_module.contract.name.value for planned_module in planned_modules]
                return loaded
        except Exception:
            pass

    return {
        "schema_version": STAGE_LEDGER_SCHEMA_VERSION,
        "dataset_id": dataset_id,
        "config_hash": config_hash,
        "source_inventory_hash": source_inventory_hash,
        "execution_mode": execution_mode,
        "planned_modules": [planned_module.contract.name.value for planned_module in planned_modules],
        "updated_at": _utc_now(),
        "stages": {},
    }


def _write_stage_ledger(path: Path, ledger: dict[str, Any]) -> None:
    persisted = dict(ledger)
    persisted["updated_at"] = _utc_now()
    _atomic_write_yaml(path, persisted)


def _write_stage_status(
    *,
    ledger: dict[str, Any],
    path: Path,
    stage_name: str,
    payload: dict[str, Any],
) -> None:
    ledger.setdefault("stages", {})
    ledger["stages"][stage_name] = payload
    _write_stage_ledger(path, ledger)


def _resumable_stage_state(
    *,
    stage_name: str,
    stage_entry: dict[str, Any] | None,
    config_hash: str,
    dependency_fingerprint: str,
    output_paths: tuple[Path, ...],
    allow_sampling_rate_only_migration: bool = False,
) -> tuple[str, list[dict[str, Any]]] | None:
    if not stage_entry:
        return None
    if stage_entry.get("output_contract_version") != _stage_output_contract_version(stage_name):
        return None
    if not _outputs_are_resumable(output_paths):
        return None

    output_summary = _collect_stage_output_summary(output_paths)
    if stage_entry.get("config_hash") != config_hash or stage_entry.get("dependency_fingerprint") != dependency_fingerprint:
        if not allow_sampling_rate_only_migration:
            return None
        if stage_entry.get("status") != "completed" or not stage_entry.get("stage_fingerprint"):
            return None
        legacy_stage_fingerprint = _stage_fingerprint(
            config_hash=str(stage_entry.get("config_hash")),
            stage_name=stage_name,
            dependency_fingerprint=str(stage_entry.get("dependency_fingerprint")),
            output_summary=output_summary,
        )
        if stage_entry.get("stage_fingerprint") != legacy_stage_fingerprint:
            return None
        return (
            _stage_fingerprint(
                config_hash=config_hash,
                stage_name=stage_name,
                dependency_fingerprint=dependency_fingerprint,
                output_summary=output_summary,
            ),
            output_summary,
        )

    stage_fingerprint = _stage_fingerprint(
        config_hash=config_hash,
        stage_name=stage_name,
        dependency_fingerprint=dependency_fingerprint,
        output_summary=output_summary,
    )
    if stage_entry.get("status") == "completed" and stage_entry.get("stage_fingerprint"):
        if stage_entry.get("stage_fingerprint") != stage_fingerprint:
            return None
        return stage_fingerprint, output_summary

    return stage_fingerprint, output_summary


def _peak_rss_mib() -> float | None:
    try:
        import resource

        usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    except Exception:
        return None
    return float(usage) / 1024.0


def get_module_catalog() -> tuple[ModuleContract, ...]:
    """Return the named module catalog in execution order."""

    return tuple(module.describe_module() for module in _active_pipeline_modules())


def plan_pipeline(
    config: PipelineConfig,
    *,
    execution_mode: str = "run",
) -> tuple[PlannedModule, ...]:
    """Build a dry-run execution plan from the configured module catalog."""

    return tuple(
        PlannedModule(contract=contract, resolved_outputs=contract.resolve_output_paths(config))
        for contract in _module_catalog_for_run(config, execution_mode=execution_mode)
    )


def render_pipeline_plan(
    config: PipelineConfig,
    *,
    execution_mode: str = "run",
) -> str:
    """Render the pipeline plan for CLI output."""

    lines = [
        "Pipeline module plan",
        f"Dataset: {config.dataset.dataset_id}",
        f"Execution mode: {execution_mode}",
        f"Metric version: {config.methodology.metric_version}",
        f"Sampling rates: {', '.join(f'1:{rate}' for rate in config.sampling.normalized_rates())}",
        f"Flow key: {', '.join(config.methodology.flow_key_fields)}",
        f"Inactivity timeout: {config.methodology.inactivity_timeout_seconds}s",
        f"Duration cohort split: {config.methodology.duration_cohort_split_seconds}s",
        f"Size basis: {config.methodology.size_basis}",
        f"Byte basis: {config.methodology.byte_basis}",
        f"Quick sample: {config.runtime.quick_sample}",
        f"Legacy distribution plots enabled: {config.runtime.enable_plots}",
        f"Resume enabled: {config.runtime.resume}",
        "",
    ]
    for module in plan_pipeline(config, execution_mode=execution_mode):
        lines.append(f"{module.contract.name}: {module.contract.description}")
        for output in module.resolved_outputs:
            lines.append(f"  output -> {output}")
    return "\n".join(lines)


def run_pipeline(
    config: PipelineConfig,
    *,
    dry_run: bool = False,
    execution_mode: str = "run",
) -> tuple[PlannedModule, ...]:
    """Run or dry-run the pipeline for one dataset."""

    planned_modules = plan_pipeline(config, execution_mode=execution_mode)
    if dry_run:
        return planned_modules
    runtime_notes, previous_address_space_limit = _prepare_runtime_environment(config)

    module_sequence = _module_sequence_for_run(config, execution_mode=execution_mode)
    dataset_id = config.dataset.dataset_id
    pipeline_start = perf_counter()
    artifact_paths = build_artifact_paths(config)
    artifact_paths.results_meta_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.results_logs_dir.mkdir(parents=True, exist_ok=True)
    config_hash = _build_config_hash(config)
    source_inventory_hash = _build_source_inventory_hash(config)
    previous_run_manifest = _load_previous_run_manifest(artifact_paths.run_manifest)
    _write_run_manifest(
        config=config,
        planned_modules=planned_modules,
        output_path=artifact_paths.run_manifest,
        config_hash=config_hash,
        source_inventory_hash=source_inventory_hash,
        stage_ledger_path=artifact_paths.stage_ledger,
        execution_mode=execution_mode,
    )
    stage_ledger = _load_stage_ledger(
        dataset_id=dataset_id,
        path=artifact_paths.stage_ledger,
        config_hash=config_hash,
        source_inventory_hash=source_inventory_hash,
        planned_modules=planned_modules,
        execution_mode=execution_mode,
    )
    _write_stage_ledger(artifact_paths.stage_ledger, stage_ledger)

    try:
        with runtime_log_sink(artifact_paths.runtime_log):
            for runtime_note in runtime_notes:
                emit_runtime_event(runtime_note)
            emit_runtime_event(f"[dataset {dataset_id}] execution mode -> {execution_mode}")
            emit_runtime_event(
                f"[dataset {dataset_id}] starting pipeline with {len(module_sequence)} modules"
            )
            dependency_fingerprint: str | None = None
            downstream_invalidated = False

            with progress_bar(
                total=len(module_sequence),
                desc=f"{dataset_id}: modules",
                unit="module",
            ) as bar:
                for module_index, module in enumerate(module_sequence, start=1):
                    contract = module.describe_module()
                    stage_name = contract.name.value
                    stage_contract_version = _stage_output_contract_version(contract.name)
                    stage_config_hash = _build_stage_config_hash(config, contract.name)
                    stage_config_validator = getattr(module, "validate_module_config", None)
                    if callable(stage_config_validator):
                        stage_config_validator(config)
                    if dependency_fingerprint is None:
                        dependency_fingerprint = _build_root_dependency_fingerprint(
                            stage_config_hash,
                            source_inventory_hash,
                        )
                    output_paths = _resolve_stage_output_paths(contract.name, artifact_paths)
                    stage_entry = stage_ledger.get("stages", {}).get(stage_name)
                    resumable_state = None
                    if config.runtime.resume and not downstream_invalidated:
                        resumable_state = _resumable_stage_state(
                            stage_name=stage_name,
                            stage_entry=stage_entry,
                            config_hash=stage_config_hash,
                            dependency_fingerprint=dependency_fingerprint,
                            output_paths=output_paths,
                            allow_sampling_rate_only_migration=_can_migrate_sampling_rate_only_stage(
                                stage_name=stage_name,
                                stage_entry=stage_entry,
                                previous_run_manifest=previous_run_manifest,
                                config=config,
                            ),
                        )
                    if resumable_state is not None:
                        stage_fingerprint, output_summary = resumable_state
                        if (
                            not stage_entry
                            or stage_entry.get("status") != "completed"
                            or stage_entry.get("stage_fingerprint") != stage_fingerprint
                        ):
                            _write_stage_status(
                                ledger=stage_ledger,
                                path=artifact_paths.stage_ledger,
                                stage_name=stage_name,
                                payload={
                                    "stage_name": stage_name,
                                    "status": "completed",
                                    "config_hash": stage_config_hash,
                                    "dependency_fingerprint": dependency_fingerprint,
                                    "stage_fingerprint": stage_fingerprint,
                                    "output_contract_version": stage_contract_version,
                                    "expected_outputs": [str(path) for path in output_paths],
                                    "output_summary": output_summary,
                                    "started_at": (
                                        stage_entry.get("started_at")
                                        if stage_entry is not None
                                        else _utc_now()
                                    ),
                                    "completed_at": _utc_now(),
                                    "elapsed_seconds": stage_entry.get("elapsed_seconds", 0.0)
                                    if stage_entry is not None
                                    else 0.0,
                                    "peak_rss_mib": stage_entry.get("peak_rss_mib")
                                    if stage_entry is not None
                                    else None,
                                },
                            )
                        emit_runtime_event(
                            f"[dataset {dataset_id}] [{module_index}/{len(module_sequence)}] "
                            f"{contract.name} skipped via resume"
                        )
                        dependency_fingerprint = stage_fingerprint
                        bar.update(1)
                        continue

                    downstream_invalidated = True
                    if _should_preserve_same_contract_stage_outputs(
                        stage_name=stage_name,
                        stage_entry=stage_entry,
                        config_hash=stage_config_hash,
                        dependency_fingerprint=dependency_fingerprint,
                        output_contract_version=stage_contract_version,
                    ):
                        emit_runtime_event(
                            f"[dataset {dataset_id}] [{module_index}/{len(module_sequence)}] "
                            f"{contract.name} preserving partial outputs from failed same-contract run"
                        )
                    else:
                        _cleanup_stage_outputs(output_paths)
                    module_start = perf_counter()
                    emit_runtime_event(
                        f"[dataset {dataset_id}] [{module_index}/{len(module_sequence)}] {contract.name} starting"
                    )
                    _write_stage_status(
                        ledger=stage_ledger,
                        path=artifact_paths.stage_ledger,
                        stage_name=stage_name,
                        payload={
                            "stage_name": stage_name,
                            "status": "started",
                            "config_hash": stage_config_hash,
                            "dependency_fingerprint": dependency_fingerprint,
                            "output_contract_version": stage_contract_version,
                            "expected_outputs": [str(path) for path in output_paths],
                            "started_at": _utc_now(),
                        },
                    )
                    try:
                        module.run_module(config)
                    except BaseException:
                        module_elapsed = perf_counter() - module_start
                        peak_rss_mib = _peak_rss_mib()
                        _write_stage_status(
                            ledger=stage_ledger,
                            path=artifact_paths.stage_ledger,
                            stage_name=stage_name,
                            payload={
                                "stage_name": stage_name,
                                "status": "failed",
                                "config_hash": stage_config_hash,
                                "dependency_fingerprint": dependency_fingerprint,
                                "output_contract_version": stage_contract_version,
                                "expected_outputs": [str(path) for path in output_paths],
                                "output_summary": _collect_stage_output_summary(output_paths),
                                "started_at": stage_ledger["stages"][stage_name]["started_at"],
                                "failed_at": _utc_now(),
                                "elapsed_seconds": round(module_elapsed, 6),
                                "peak_rss_mib": peak_rss_mib,
                            },
                        )
                        _cleanup_temporary_workspace(artifact_paths.tmp_dir)
                        emit_runtime_event(
                            f"[dataset {dataset_id}] [{module_index}/{len(module_sequence)}] "
                            f"{contract.name} failed after {format_elapsed(module_elapsed)}"
                        )
                        raise

                    bar.update(1)
                    module_elapsed = perf_counter() - module_start
                    peak_rss_mib = _peak_rss_mib()
                    output_summary = _collect_stage_output_summary(output_paths)
                    stage_fingerprint = _stage_fingerprint(
                        config_hash=stage_config_hash,
                        stage_name=stage_name,
                        dependency_fingerprint=dependency_fingerprint,
                        output_summary=output_summary,
                    )
                    _write_stage_status(
                        ledger=stage_ledger,
                        path=artifact_paths.stage_ledger,
                        stage_name=stage_name,
                        payload={
                            "stage_name": stage_name,
                            "status": "completed",
                            "config_hash": stage_config_hash,
                            "dependency_fingerprint": dependency_fingerprint,
                            "stage_fingerprint": stage_fingerprint,
                            "output_contract_version": stage_contract_version,
                            "expected_outputs": [str(path) for path in output_paths],
                            "output_summary": output_summary,
                            "started_at": stage_ledger["stages"][stage_name]["started_at"],
                            "completed_at": _utc_now(),
                            "elapsed_seconds": round(module_elapsed, 6),
                            "peak_rss_mib": peak_rss_mib,
                        },
                    )
                    _raise_if_memory_budget_exceeded(
                        config=config,
                        stage_name=stage_name,
                        peak_rss_mib=peak_rss_mib,
                    )
                    emit_runtime_event(
                        f"[dataset {dataset_id}] [{module_index}/{len(module_sequence)}] "
                        f"{contract.name} completed in {format_elapsed(module_elapsed)}"
                    )
                    dependency_fingerprint = stage_fingerprint

            pipeline_elapsed = perf_counter() - pipeline_start
            if _cleanup_temporary_workspace(artifact_paths.tmp_dir):
                emit_runtime_event(
                    f"[dataset {dataset_id}] removed temporary workspace"
                )
            emit_runtime_event(
                f"[dataset {dataset_id}] pipeline completed in {format_elapsed(pipeline_elapsed)}"
            )
    finally:
        _restore_process_memory_limit(previous_address_space_limit)

    return planned_modules


def plan_batch_runs(config: BatchConfig) -> tuple[PlannedDatasetRun, ...]:
    """Resolve one dataset-folder run per configured dataset directory."""

    dataset_dirs = _discover_dataset_dirs(config)
    planned_runs: list[PlannedDatasetRun] = []

    for dataset_dir in dataset_dirs:
        capture_files = _discover_capture_files(dataset_dir, config.discovery.capture_glob)
        if not capture_files:
            continue

        run_id = _derive_run_id(dataset_dir)
        pipeline_config = PipelineConfig(
            config_path=config.config_path,
            dataset=_build_dataset_config(config, dataset_dir, run_id),
            output=_build_output_config(config, dataset_dir.name),
            methodology=config.methodology,
            sampling=config.sampling,
            runtime=config.runtime,
        )
        planned_runs.append(
            PlannedDatasetRun(
                dataset_name=dataset_dir.name,
                run_id=run_id,
                source_dir=dataset_dir,
                capture_files=capture_files,
                pipeline_config=pipeline_config,
            )
        )

    if not planned_runs:
        raise FileNotFoundError(
            f"No dataset subfolders with supported capture files were found under {config.discovery.datasets_root}"
        )

    return tuple(sorted(planned_runs, key=lambda run: _natural_sort_key(run.dataset_name)))


def render_batch_plan(config: BatchConfig, *, execution_mode: str = "run") -> str:
    """Render the resolved dataset-root plan for CLI output."""

    lines = [
        "Batch pipeline plan",
        f"Execution mode: {execution_mode}",
        f"Datasets root: {config.discovery.datasets_root}",
        f"Dataset glob: {config.discovery.dataset_glob}",
        f"Capture glob: {config.discovery.capture_glob}",
        f"Flow key: {', '.join(config.methodology.flow_key_fields)}",
        f"Inactivity timeout: {config.methodology.inactivity_timeout_seconds}s",
        f"Sampling rates: {', '.join(f'1:{rate}' for rate in config.sampling.normalized_rates())}",
        f"Quick sample: {config.runtime.quick_sample}",
        f"Legacy distribution plots enabled: {config.runtime.enable_plots}",
        f"Resume enabled: {config.runtime.resume}",
        "",
    ]

    for run in plan_batch_runs(config):
        artifact_paths = build_artifact_paths(run.pipeline_config)
        lines.extend(
            (
                f"[{run.dataset_name}] {len(run.capture_files)} capture files",
                f"  run id -> {run.run_id}",
                f"  source dir -> {run.source_dir}",
                f"  raw glob -> {run.pipeline_config.dataset.raw_glob}",
                f"  meta dir -> {artifact_paths.results_meta_dir}",
                f"  ground truth overview -> {artifact_paths.ground_truth_overview}",
                f"  coverage summary -> {artifact_paths.coverage_summary}",
                f"  metric summary -> {artifact_paths.metric_summary}",
                f"  values txt -> {artifact_paths.flow_analysis_values_txt}",
                f"  logs dir -> {artifact_paths.results_logs_dir}",
            )
        )

    return "\n".join(lines)


def run_batch(
    config: BatchConfig,
    *,
    dry_run: bool = False,
    execution_mode: str = "run",
) -> tuple[PlannedDatasetRun, ...]:
    """Run the pipeline once per discovered dataset folder."""

    planned_runs = plan_batch_runs(config)
    if dry_run:
        return planned_runs

    batch_start = perf_counter()
    emit_runtime_event(f"[batch] starting {len(planned_runs)} dataset runs")

    with progress_bar(
        total=len(planned_runs),
        desc="batch datasets",
        unit="dataset",
        leave=True,
    ) as bar:
        for run_index, planned_run in enumerate(planned_runs, start=1):
            dataset_start = perf_counter()
            emit_runtime_event(
                f"[batch] [{run_index}/{len(planned_runs)}] "
                f"{planned_run.run_id} starting with {len(planned_run.capture_files)} capture files"
            )
            try:
                run_pipeline(
                    planned_run.pipeline_config,
                    dry_run=False,
                    execution_mode=execution_mode,
                )
            except BaseException:
                dataset_elapsed = perf_counter() - dataset_start
                emit_runtime_event(
                    f"[batch] [{run_index}/{len(planned_runs)}] "
                    f"{planned_run.run_id} failed after {format_elapsed(dataset_elapsed)}"
                )
                raise

            bar.update(1)
            dataset_elapsed = perf_counter() - dataset_start
            emit_runtime_event(
                f"[batch] [{run_index}/{len(planned_runs)}] "
                f"{planned_run.run_id} completed in {format_elapsed(dataset_elapsed)}"
            )

    batch_elapsed = perf_counter() - batch_start
    emit_runtime_event(f"[batch] completed in {format_elapsed(batch_elapsed)}")

    return planned_runs


def run_metrics_batch(config: BatchConfig, *, dry_run: bool = False) -> tuple[PlannedDatasetRun, ...]:
    """Refresh the downstream metrics stage for each resolved dataset run."""

    planned_runs = plan_batch_runs(config)
    if dry_run:
        return planned_runs

    from . import metrics as metrics_module

    batch_start = perf_counter()
    runtime_notes, previous_address_space_limit = _prepare_runtime_environment(planned_runs[0].pipeline_config)
    emit_runtime_event(f"[metrics] refreshing downstream metrics for {len(planned_runs)} dataset runs")

    try:
        for runtime_note in runtime_notes:
            emit_runtime_event(runtime_note)
        with progress_bar(
            total=len(planned_runs),
            desc="batch metrics",
            unit="dataset",
            leave=True,
        ) as bar:
            for run_index, planned_run in enumerate(planned_runs, start=1):
                dataset_start = perf_counter()
                artifact_paths = build_artifact_paths(planned_run.pipeline_config)
                planned_modules = plan_pipeline(planned_run.pipeline_config)
                config_hash = _build_config_hash(planned_run.pipeline_config)
                source_inventory_hash = _build_source_inventory_hash(planned_run.pipeline_config)
                stage_ledger = _load_stage_ledger(
                    dataset_id=planned_run.run_id,
                    path=artifact_paths.stage_ledger,
                    config_hash=config_hash,
                    source_inventory_hash=source_inventory_hash,
                    planned_modules=planned_modules,
                    execution_mode="run",
                )
                metrics_dependency_fingerprint = _resolve_metrics_refresh_dependency_fingerprint(
                    stage_ledger=stage_ledger,
                    config=planned_run.pipeline_config,
                    source_inventory_hash=source_inventory_hash,
                    artifact_paths=artifact_paths,
                )
                output_paths = _resolve_stage_output_paths(ModuleName.METRICS, artifact_paths)
                metrics_contract_version = _stage_output_contract_version(ModuleName.METRICS)
                metrics_config_hash = _build_stage_config_hash(
                    planned_run.pipeline_config,
                    ModuleName.METRICS,
                )
                emit_runtime_event(
                    f"[metrics] [{run_index}/{len(planned_runs)}] {planned_run.run_id} refreshing metrics"
                )
                metrics_stage_entry = stage_ledger.get("stages", {}).get(ModuleName.METRICS.value)
                if _should_preserve_same_contract_stage_outputs(
                    stage_name=ModuleName.METRICS.value,
                    stage_entry=metrics_stage_entry,
                    config_hash=metrics_config_hash,
                    dependency_fingerprint=metrics_dependency_fingerprint,
                    output_contract_version=metrics_contract_version,
                ):
                    emit_runtime_event(
                        f"[metrics] [{run_index}/{len(planned_runs)}] "
                        f"{planned_run.run_id} preserving reusable same-contract metrics outputs"
                    )
                else:
                    _cleanup_stage_outputs(output_paths)
                _write_stage_status(
                    ledger=stage_ledger,
                    path=artifact_paths.stage_ledger,
                    stage_name=ModuleName.METRICS.value,
                    payload={
                        "stage_name": ModuleName.METRICS.value,
                        "status": "started",
                        "config_hash": metrics_config_hash,
                        "dependency_fingerprint": metrics_dependency_fingerprint,
                        "output_contract_version": metrics_contract_version,
                        "expected_outputs": [str(path) for path in output_paths],
                        "started_at": _utc_now(),
                    },
                )
                try:
                    metrics_module.run_module(planned_run.pipeline_config)
                except BaseException:
                    dataset_elapsed = perf_counter() - dataset_start
                    peak_rss_mib = _peak_rss_mib()
                    _write_stage_status(
                        ledger=stage_ledger,
                        path=artifact_paths.stage_ledger,
                        stage_name=ModuleName.METRICS.value,
                        payload={
                            "stage_name": ModuleName.METRICS.value,
                            "status": "failed",
                            "config_hash": metrics_config_hash,
                            "dependency_fingerprint": metrics_dependency_fingerprint,
                            "output_contract_version": metrics_contract_version,
                            "expected_outputs": [str(path) for path in output_paths],
                            "output_summary": _collect_stage_output_summary(output_paths),
                            "started_at": stage_ledger["stages"][ModuleName.METRICS.value]["started_at"],
                            "failed_at": _utc_now(),
                            "elapsed_seconds": round(dataset_elapsed, 6),
                            "peak_rss_mib": peak_rss_mib,
                        },
                    )
                    emit_runtime_event(
                        f"[metrics] [{run_index}/{len(planned_runs)}] "
                        f"{planned_run.run_id} failed after {format_elapsed(dataset_elapsed)}"
                    )
                    raise

                dataset_elapsed = perf_counter() - dataset_start
                peak_rss_mib = _peak_rss_mib()
                output_summary = _collect_stage_output_summary(output_paths)
                stage_fingerprint = _stage_fingerprint(
                    config_hash=metrics_config_hash,
                    stage_name=ModuleName.METRICS.value,
                    dependency_fingerprint=metrics_dependency_fingerprint,
                    output_summary=output_summary,
                )
                _write_stage_status(
                    ledger=stage_ledger,
                    path=artifact_paths.stage_ledger,
                    stage_name=ModuleName.METRICS.value,
                    payload={
                        "stage_name": ModuleName.METRICS.value,
                        "status": "completed",
                        "config_hash": metrics_config_hash,
                        "dependency_fingerprint": metrics_dependency_fingerprint,
                        "stage_fingerprint": stage_fingerprint,
                        "output_contract_version": metrics_contract_version,
                        "expected_outputs": [str(path) for path in output_paths],
                        "output_summary": output_summary,
                        "started_at": stage_ledger["stages"][ModuleName.METRICS.value]["started_at"],
                        "completed_at": _utc_now(),
                        "elapsed_seconds": round(dataset_elapsed, 6),
                        "peak_rss_mib": peak_rss_mib,
                    },
                )
                _raise_if_memory_budget_exceeded(
                    config=planned_run.pipeline_config,
                    stage_name=ModuleName.METRICS.value,
                    peak_rss_mib=peak_rss_mib,
                )
                emit_runtime_event(
                    f"[metrics] [{run_index}/{len(planned_runs)}] "
                    f"{planned_run.run_id} completed in {format_elapsed(dataset_elapsed)}"
                )
                bar.update(1)
    finally:
        _restore_process_memory_limit(previous_address_space_limit)

    batch_elapsed = perf_counter() - batch_start
    emit_runtime_event(f"[metrics] completed in {format_elapsed(batch_elapsed)}")
    return planned_runs


def _resolve_metrics_refresh_dependency_fingerprint(
    *,
    stage_ledger: dict[str, Any],
    config: PipelineConfig,
    source_inventory_hash: str,
    artifact_paths,
) -> str:
    dependency_fingerprint: str | None = None
    stage_entries = stage_ledger.get("stages", {})
    for module_name in METRICS_REFRESH_UPSTREAM_STAGES:
        stage_name = module_name.value
        stage_config_hash = _build_stage_config_hash(config, module_name)
        if dependency_fingerprint is None:
            dependency_fingerprint = _build_root_dependency_fingerprint(
                stage_config_hash,
                source_inventory_hash,
            )
        stage_entry = stage_entries.get(stage_name)
        if not stage_entry:
            raise ConfigError(
                "metrics refresh requires current upstream stage ledger entries. "
                f"Missing stage: {stage_name}. Run the full pipeline first."
            )
        if stage_entry.get("status") != "completed":
            raise ConfigError(
                "metrics refresh requires completed upstream stages. "
                f"Stage {stage_name} is {stage_entry.get('status')!r}. Run the full pipeline first."
            )
        if stage_entry.get("config_hash") != stage_config_hash:
            raise ConfigError(
                "metrics refresh cannot reuse upstream artifacts from a different runtime config. "
                f"Stale stage: {stage_name}. Run the full pipeline first."
            )
        if stage_entry.get("dependency_fingerprint") != dependency_fingerprint:
            raise ConfigError(
                "metrics refresh cannot reuse upstream artifacts with stale dependencies. "
                f"Stale stage: {stage_name}. Run the full pipeline first."
            )
        expected_contract_version = _stage_output_contract_version(module_name)
        if stage_entry.get("output_contract_version") != expected_contract_version:
            raise ConfigError(
                "metrics refresh cannot reuse upstream artifacts from an older output contract. "
                f"Stage {stage_name} has version {stage_entry.get('output_contract_version')!r}; "
                f"expected {expected_contract_version}. Run the full pipeline first."
            )
        output_paths = _resolve_stage_output_paths(module_name, artifact_paths)
        if not _outputs_are_resumable(output_paths):
            raise ConfigError(
                "metrics refresh requires readable upstream outputs. "
                f"Stage {stage_name} outputs are missing or invalid. Run the full pipeline first."
            )
        output_summary = _collect_stage_output_summary(output_paths)
        stage_fingerprint = _stage_fingerprint(
            config_hash=stage_config_hash,
            stage_name=stage_name,
            dependency_fingerprint=dependency_fingerprint,
            output_summary=output_summary,
        )
        if stage_entry.get("stage_fingerprint") != stage_fingerprint:
            raise ConfigError(
                "metrics refresh cannot reuse upstream artifacts whose output summary changed after ledgering. "
                f"Stale stage: {stage_name}. Run the full pipeline first."
            )
        dependency_fingerprint = stage_fingerprint

    if dependency_fingerprint is None:
        raise ConfigError("metrics refresh found no upstream stages to validate.")
    return dependency_fingerprint


def clean_batch_outputs(
    config: BatchConfig,
    *,
    dry_run: bool = False,
) -> tuple[CleanupSummary, ...]:
    """Remove generated cache and result paths for the resolved dataset runs."""

    planned_runs = plan_batch_runs(config)
    summaries: list[CleanupSummary] = []
    action_label = "would remove" if dry_run else "removing"
    emit_runtime_event(f"[clean] {action_label} generated outputs for {len(planned_runs)} dataset runs")

    with progress_bar(
        total=len(planned_runs),
        desc="batch cleanup",
        unit="dataset",
        leave=True,
    ) as bar:
        for planned_run in planned_runs:
            artifact_paths = build_artifact_paths(planned_run.pipeline_config)
            cleanup_targets = (
                artifact_paths.staged_dir,
                artifact_paths.processed_dir,
                artifact_paths.results_meta_dir,
                artifact_paths.results_tables_dir,
                artifact_paths.results_plots_dir,
                artifact_paths.results_logs_dir,
            )
            removed_paths: list[Path] = []
            missing_paths: list[Path] = []

            for target in cleanup_targets:
                if target.exists():
                    removed_paths.append(target)
                    if not dry_run:
                        shutil.rmtree(target)
                else:
                    missing_paths.append(target)

            if not dry_run:
                _prune_empty_directory(config.output.results_root / planned_run.dataset_name)

            summaries.append(
                CleanupSummary(
                    dataset_name=planned_run.dataset_name,
                    run_id=planned_run.run_id,
                    removed_paths=tuple(removed_paths),
                    missing_paths=tuple(missing_paths),
                )
            )
            emit_runtime_event(
                f"[clean] {planned_run.run_id}: {len(removed_paths)} removed, {len(missing_paths)} already absent"
            )
            bar.update(1)

    return tuple(summaries)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint used by the canonical script wrapper."""

    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        batch_config, run_config, dataset_template = build_batch_config_from_run_config(
            datasets_root=args.datasets_root,
            run_config_path=args.run_config,
            dataset_template_path=args.dataset_template,
        )
    except ConfigError as exc:
        print(f"Configuration error: {exc}")
        return 2

    if args.command == "validate-config":
        print(_render_active_config_summary(batch_config, run_config, dataset_template))
        return 0

    if args.command == "plan":
        print(render_batch_plan(batch_config))
        return 0

    if args.command == "clean":
        cleanup_summaries = clean_batch_outputs(batch_config, dry_run=args.dry_run)
        print(render_cleanup_summary(batch_config, cleanup_summaries, dry_run=args.dry_run))
        return 0

    if args.command == "metrics":
        try:
            if args.dry_run:
                run_metrics_batch(batch_config, dry_run=True)
                print(render_batch_plan(batch_config))
                return 0
            run_metrics_batch(batch_config, dry_run=False)
            return 0
        except ConfigError as exc:
            print(f"Configuration error: {exc}")
            return 2

    execution_mode = "baseline" if args.command == "baseline" else "run"

    try:
        if args.dry_run:
            run_batch(batch_config, dry_run=True, execution_mode=execution_mode)
            print(render_batch_plan(batch_config, execution_mode=execution_mode))
            return 0

        _persist_resolved_dataset_snapshots(batch_config, run_config, dataset_template)
        run_batch(batch_config, dry_run=False, execution_mode=execution_mode)
        return 0
    except ConfigError as exc:
        print(f"Configuration error: {exc}")
        return 2


def main_entry() -> None:
    """Console-script wrapper."""

    raise SystemExit(main())


def _persist_resolved_dataset_snapshots(batch_config, run_config, dataset_template) -> None:
    for planned_run in plan_batch_runs(batch_config):
        artifact_paths = build_artifact_paths(planned_run.pipeline_config)
        artifact_paths.results_meta_dir.mkdir(parents=True, exist_ok=True)
        artifact_paths.results_logs_dir.mkdir(parents=True, exist_ok=True)
        snapshot = build_resolved_dataset_snapshot(
            pipeline_config=planned_run.pipeline_config,
            capture_files=planned_run.capture_files,
            dataset_template=dataset_template,
            run_config=run_config,
        )
        _atomic_write_yaml(artifact_paths.resolved_dataset, snapshot)


def _render_active_config_summary(batch_config, run_config, dataset_template) -> str:
    lines = [
        "Pipeline-v3 config summary",
        f"Datasets root: {batch_config.discovery.datasets_root}",
        f"Dataset glob: {dataset_template.dataset_glob}",
        f"Capture glob: {dataset_template.raw_glob}",
        f"Cache root: {run_config.cache_root}",
        f"Results root: {run_config.results_root}",
        f"Metric version: {run_config.methodology.metric_version}",
        f"Flow key: {', '.join(run_config.methodology.flow_key_fields)}",
        f"Inactivity timeout: {run_config.methodology.inactivity_timeout_seconds}s",
        f"Duration cohort split: {run_config.methodology.duration_cohort_split_seconds}s",
        f"Sampling rates: {', '.join(f'1:{rate}' for rate in run_config.sampling.normalized_rates())}",
        f"Sampling method: {run_config.sampling.method}",
        f"Sampling bucket seconds: {run_config.sampling.bucket_seconds}",
        f"Quota rounding: {run_config.sampling.quota_rounding}",
        f"Packet selector: {run_config.sampling.selector}",
        f"Legacy distribution plots enabled: {run_config.runtime.enable_plots}",
        f"Workers: {run_config.runtime.workers}",
        f"Rate workers: {run_config.runtime.rate_workers}",
        f"Partition workers: {run_config.runtime.partition_workers}",
        f"Rate group size: {run_config.runtime.rate_group_size}",
        f"Chunk target rows: {run_config.runtime.chunk_target_rows}",
        f"Sampling memory mode: {run_config.runtime.sampling_memory_mode}",
        (
            "Sampling auto low-memory packet threshold: "
            f"{run_config.runtime.sampling_auto_low_memory_packet_threshold}"
        ),
        f"Quick sample: {run_config.runtime.quick_sample}",
        f"Progress bars: {run_config.runtime.progress_bars}",
        f"Resume enabled: {run_config.runtime.resume}",
        f"Memory budget (MiB): {run_config.runtime.memory_budget_mb}",
        f"Polars threads: {run_config.runtime.polars_threads}",
        f"GPU mode: {run_config.runtime.gpu_mode}",
        f"GPU targets: {', '.join(run_config.runtime.gpu_targets) if run_config.runtime.gpu_targets else '(none)'}",
        f"GPU fallback CPU: {run_config.runtime.gpu_fallback_cpu}",
        f"Log level: {run_config.log_level}",
        f"Require full trace: {dataset_template.require_full_trace}",
        f"Capture year floor: {dataset_template.capture_year_min}",
        f"Preferred capture year floor: {dataset_template.preferred_capture_year_min}",
    ]
    return "\n".join(lines)


def render_cleanup_summary(
    config: BatchConfig,
    cleanup_summaries: tuple[CleanupSummary, ...],
    *,
    dry_run: bool,
) -> str:
    """Render a deterministic dataset-root cleanup summary."""

    lines = [
        "Batch cleanup summary",
        f"Datasets root: {config.discovery.datasets_root}",
        f"Mode: {'dry-run' if dry_run else 'apply'}",
        "",
    ]
    action_label = "would remove" if dry_run else "removed"
    for summary in cleanup_summaries:
        lines.append(f"[{summary.dataset_name}] {action_label} {len(summary.removed_paths)} generated paths")
        for path in summary.removed_paths:
            lines.append(f"  {action_label} -> {path}")
        if summary.missing_paths:
            lines.append(f"  already absent -> {len(summary.missing_paths)} paths")

    return "\n".join(lines)


def _write_run_manifest(
    *,
    config: PipelineConfig,
    planned_modules: tuple[PlannedModule, ...],
    output_path: Path,
    config_hash: str,
    source_inventory_hash: str,
    stage_ledger_path: Path,
    execution_mode: str,
) -> None:
    manifest = {
        "dataset_id": config.dataset.dataset_id,
        "input_dir": str(config.dataset.input_dir),
        "raw_glob": config.dataset.raw_glob,
        "execution_mode": execution_mode,
        "config_hash": config_hash,
        "source_inventory_hash": source_inventory_hash,
        "flow_key_fields": list(config.methodology.flow_key_fields),
        "inactivity_timeout_seconds": config.methodology.inactivity_timeout_seconds,
        "duration_cohort_split_seconds": config.methodology.duration_cohort_split_seconds,
        "metric_version": config.methodology.metric_version.value,
        "sampling_rates": list(config.sampling.normalized_rates()),
        "sampling_method": config.sampling.method.value,
        "sampling_bucket_seconds": config.sampling.bucket_seconds,
        "quota_rounding": config.sampling.quota_rounding.value,
        "selector": config.sampling.selector.value,
        "size_basis": config.methodology.size_basis.value,
        "byte_basis": config.methodology.byte_basis.value,
        "plots_enabled": config.runtime.enable_plots,
        "workers": config.runtime.workers,
        "rate_workers": config.runtime.rate_workers,
        "partition_workers": config.runtime.partition_workers,
        "rate_group_size": config.runtime.rate_group_size,
        "chunk_target_rows": config.runtime.chunk_target_rows,
        "sampling_memory_mode": config.runtime.sampling_memory_mode.value,
        "sampling_auto_low_memory_packet_threshold": (
            config.runtime.sampling_auto_low_memory_packet_threshold
        ),
        "quick_sample": config.runtime.quick_sample,
        "progress_bars": config.runtime.progress_bars,
        "resume": config.runtime.resume,
        "memory_budget_mb": config.runtime.memory_budget_mb,
        "polars_threads": config.runtime.polars_threads,
        "gpu_mode": config.runtime.gpu_mode.value,
        "gpu_targets": list(config.runtime.gpu_targets),
        "gpu_fallback_cpu": config.runtime.gpu_fallback_cpu,
        "stage_ledger": str(stage_ledger_path),
        "modules": [planned_module.contract.name.value for planned_module in planned_modules],
    }
    _atomic_write_yaml(output_path, manifest)


def _module_catalog_for_run(
    config: PipelineConfig,
    *,
    execution_mode: str = "run",
) -> tuple[ModuleContract, ...]:
    return tuple(module.describe_module() for module in _module_sequence_for_run(config, execution_mode=execution_mode))


def _module_sequence_for_run(config: PipelineConfig, *, execution_mode: str = "run"):
    if execution_mode == "baseline":
        return _baseline_pipeline_modules()
    return _active_pipeline_modules()


def _active_pipeline_modules():
    return tuple(
        module
        for module in _pipeline_modules()
        if module.describe_module().name not in {ModuleName.PLOT_QUERY, ModuleName.PLOTTING}
    )


def _baseline_pipeline_modules():
    baseline_modules = []
    for module in _active_pipeline_modules():
        baseline_modules.append(module)
        if module.describe_module().name == ModuleName.FLOW_CONSTRUCTION:
            break
    return tuple(baseline_modules)


def _pipeline_modules():
    from . import (
        dataset_registry,
        fragment_mapping,
        flow_construction,
        ingest,
        metrics,
        packet_extraction,
        plot_query,
        plotting,
        sampling,
        sampling_plan,
    )

    return (
        dataset_registry,
        ingest,
        packet_extraction,
        flow_construction,
        sampling_plan,
        sampling,
        fragment_mapping,
        metrics,
        plot_query,
        plotting,
    )


def _build_dataset_config(config: BatchConfig, dataset_dir: Path, run_id: str):
    from .config import DatasetConfig

    return DatasetConfig(
        dataset_id=run_id,
        input_dir=dataset_dir,
        raw_glob=config.discovery.capture_glob,
    )


def _build_output_config(config: BatchConfig, dataset_name: str):
    from .config import OutputConfig

    return OutputConfig(
        staged_dir=config.output.staged_root,
        processed_dir=config.output.processed_root,
        results_meta_dir=config.output.results_root / dataset_name / "meta",
        results_tables_dir=config.output.results_root / dataset_name / "tables",
        results_plots_dir=config.output.results_root / dataset_name / "plots",
        results_logs_dir=config.output.results_root / dataset_name / "logs",
    )


def _discover_dataset_dirs(config: BatchConfig) -> tuple[Path, ...]:
    datasets_root = config.discovery.datasets_root
    if not datasets_root.exists():
        raise FileNotFoundError(f"Configured datasets root does not exist: {datasets_root}")
    if not datasets_root.is_dir():
        raise NotADirectoryError(f"Configured datasets root is not a directory: {datasets_root}")

    dataset_dirs = tuple(
        sorted(
            (path for path in datasets_root.glob(config.discovery.dataset_glob) if path.is_dir()),
            key=lambda path: _natural_sort_key(path.name),
        )
    )
    if dataset_dirs:
        return dataset_dirs

    direct_capture_files = _discover_capture_files(datasets_root, config.discovery.capture_glob)
    if direct_capture_files:
        return (datasets_root,)

    raise FileNotFoundError(
        f"No dataset subfolders matched {config.discovery.dataset_glob!r} under {datasets_root}, "
        f"and no supported capture files matched {config.discovery.capture_glob!r} directly inside it"
    )


def _discover_capture_files(dataset_dir: Path, capture_glob: str) -> tuple[Path, ...]:
    capture_files: list[Path] = []
    for path in sorted(
        (candidate for candidate in dataset_dir.glob(capture_glob) if candidate.is_file()),
        key=lambda candidate: _natural_sort_key(candidate.name),
    ):
        try:
            infer_capture_details(path)
        except ValueError:
            continue
        capture_files.append(path)
    return tuple(capture_files)


def _derive_run_id(dataset_dir: Path) -> str:
    return _slugify(dataset_dir.name)


def _slugify(value: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("._-")
    return slug or "capture_run"


def _natural_sort_key(value: str) -> tuple[object, ...]:
    return tuple(int(part) if part.isdigit() else part.lower() for part in re.split(r"(\d+)", value))


def _prune_empty_directory(path: Path) -> None:
    if path.exists() and path.is_dir() and not any(path.iterdir()):
        path.rmdir()


__all__ = [
    "CleanupSummary",
    "PlannedDatasetRun",
    "PlannedModule",
    "clean_batch_outputs",
    "get_module_catalog",
    "main",
    "main_entry",
    "plan_batch_runs",
    "plan_pipeline",
    "render_cleanup_summary",
    "render_batch_plan",
    "render_pipeline_plan",
    "run_batch",
    "run_metrics_batch",
    "run_pipeline",
]
