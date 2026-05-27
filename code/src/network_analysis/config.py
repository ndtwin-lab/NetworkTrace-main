"""Configuration loaders for the active pipeline-v2 layout."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from .constants import (
    DEFAULT_BYTE_BASIS,
    DEFAULT_DURATION_COHORT_SPLIT_SECONDS,
    DEFAULT_FLOW_KEY_FIELDS,
    DEFAULT_GPU_MODE,
    DEFAULT_INACTIVITY_TIMEOUT_SECONDS,
    DEFAULT_METRIC_VERSION,
    DEFAULT_SAMPLING_MEMORY_MODE,
    DEFAULT_SAMPLING_METHOD,
    DEFAULT_SAMPLING_BUCKET_SECONDS,
    DEFAULT_SAMPLING_QUOTA_ROUNDING,
    DEFAULT_SAMPLING_RATES,
    DEFAULT_SAMPLING_SELECTOR,
    DEFAULT_SIZE_BASIS,
)
from .types import (
    ByteBasis,
    GpuMode,
    MetricVersion,
    PacketSelector,
    QuotaRounding,
    SamplingMemoryMode,
    SamplingMethod,
    SizeBasis,
)

DEFAULT_DATASET_GLOB = "*"
DEFAULT_CAPTURE_GLOB = "*.pcap*"
DEFAULT_DATASET_TEMPLATE_PATH = Path("configs/dataset_template.yaml")
DEFAULT_RUN_CONFIG_PATH = Path("configs/run_conf.yaml")
DEFAULT_RUNTIME_MEMORY_BUDGET_MB = 20_480
DEFAULT_RUNTIME_RATE_WORKERS = 2
DEFAULT_RUNTIME_PARTITION_WORKERS = 1
DEFAULT_RUNTIME_RATE_GROUP_SIZE = 2
DEFAULT_RUNTIME_CHUNK_TARGET_ROWS = 250_000
DEFAULT_RUNTIME_POLARS_THREADS = 1
DEFAULT_RUNTIME_SAMPLING_AUTO_LOW_MEMORY_PACKET_THRESHOLD = 100_000_000


class ConfigError(ValueError):
    """Raised when configuration content is invalid."""


class BatchConfigError(ConfigError):
    """Raised when dataset-root configuration content is invalid."""


@dataclass(frozen=True)
class DatasetConfig:
    """Dataset discovery settings for one resolved dataset run."""

    dataset_id: str
    input_dir: Path
    raw_glob: str = DEFAULT_CAPTURE_GLOB


@dataclass(frozen=True)
class OutputConfig:
    """Repository output locations used by pipeline modules."""

    staged_dir: Path
    processed_dir: Path
    results_meta_dir: Path
    results_tables_dir: Path
    results_plots_dir: Path
    results_logs_dir: Path


@dataclass(frozen=True)
class MethodologyConfig:
    """Methodology choices that must remain explicit and reproducible."""

    metric_version: MetricVersion = MetricVersion(DEFAULT_METRIC_VERSION)
    flow_key_fields: tuple[str, ...] = DEFAULT_FLOW_KEY_FIELDS
    inactivity_timeout_seconds: int = DEFAULT_INACTIVITY_TIMEOUT_SECONDS
    duration_cohort_split_seconds: int = DEFAULT_DURATION_COHORT_SPLIT_SECONDS
    size_basis: SizeBasis = SizeBasis(DEFAULT_SIZE_BASIS)
    byte_basis: ByteBasis = ByteBasis(DEFAULT_BYTE_BASIS)

    def requested_size_bases(self) -> tuple[SizeBasis, ...]:
        """Return the concrete size bases that downstream modules should compute."""

        if self.size_basis == SizeBasis.BOTH:
            return (SizeBasis.PACKETS, SizeBasis.BYTES)
        return (self.size_basis,)


@dataclass(frozen=True)
class SamplingConfig:
    """Sampling settings used by later pipeline modules."""

    rates: tuple[int, ...] = DEFAULT_SAMPLING_RATES
    method: SamplingMethod = SamplingMethod(DEFAULT_SAMPLING_METHOD)
    bucket_seconds: int = DEFAULT_SAMPLING_BUCKET_SECONDS
    quota_rounding: QuotaRounding = QuotaRounding(DEFAULT_SAMPLING_QUOTA_ROUNDING)
    selector: PacketSelector = PacketSelector(DEFAULT_SAMPLING_SELECTOR)

    def normalized_rates(self) -> tuple[int, ...]:
        """Return configured sampling rates with the mandatory 1:1 baseline."""

        return tuple(dict.fromkeys((1, *self.rates)))


@dataclass(frozen=True)
class RuntimeConfig:
    """Runtime and orchestration options for local execution."""

    workers: int = 1
    rate_workers: int = DEFAULT_RUNTIME_RATE_WORKERS
    partition_workers: int = DEFAULT_RUNTIME_PARTITION_WORKERS
    rate_group_size: int = DEFAULT_RUNTIME_RATE_GROUP_SIZE
    chunk_target_rows: int = DEFAULT_RUNTIME_CHUNK_TARGET_ROWS
    sampling_memory_mode: SamplingMemoryMode = SamplingMemoryMode(DEFAULT_SAMPLING_MEMORY_MODE)
    sampling_auto_low_memory_packet_threshold: int = DEFAULT_RUNTIME_SAMPLING_AUTO_LOW_MEMORY_PACKET_THRESHOLD
    quick_sample: bool = False
    enable_plots: bool = False
    progress_bars: bool = True
    resume: bool = True
    memory_budget_mb: int | None = DEFAULT_RUNTIME_MEMORY_BUDGET_MB
    polars_threads: int | None = DEFAULT_RUNTIME_POLARS_THREADS
    gpu_mode: GpuMode = GpuMode(DEFAULT_GPU_MODE)
    gpu_targets: tuple[str, ...] = ()
    gpu_fallback_cpu: bool = True


@dataclass(frozen=True)
class PipelineConfig:
    """Top-level pipeline configuration for one dataset run."""

    config_path: Path
    dataset: DatasetConfig
    output: OutputConfig
    methodology: MethodologyConfig
    sampling: SamplingConfig
    runtime: RuntimeConfig

    def summary_lines(self) -> tuple[str, ...]:
        """Render a concise summary for configuration validation output."""

        return (
            f"Config: {self.config_path}",
            f"Dataset: {self.dataset.dataset_id}",
            f"Input dir: {self.dataset.input_dir}",
            f"Metric version: {self.methodology.metric_version}",
            f"Flow key: {', '.join(self.methodology.flow_key_fields)}",
            f"Inactivity timeout: {self.methodology.inactivity_timeout_seconds}s",
            f"Duration cohort split: {self.methodology.duration_cohort_split_seconds}s",
            f"Sampling rates: {', '.join(f'1:{rate}' for rate in self.sampling.normalized_rates())}",
            f"Sampling method: {self.sampling.method}",
            f"Sampling bucket seconds: {self.sampling.bucket_seconds}",
            f"Quota rounding: {self.sampling.quota_rounding}",
            f"Packet selector: {self.sampling.selector}",
            f"Size basis: {self.methodology.size_basis}",
            f"Byte basis: {self.methodology.byte_basis}",
            f"Staged dir: {self.output.staged_dir}",
            f"Processed dir: {self.output.processed_dir}",
            f"Results meta dir: {self.output.results_meta_dir}",
            f"Results tables dir: {self.output.results_tables_dir}",
            f"Results plots dir: {self.output.results_plots_dir}",
            f"Results logs dir: {self.output.results_logs_dir}",
            f"Workers: {self.runtime.workers}",
            f"Rate workers: {self.runtime.rate_workers}",
            f"Partition workers: {self.runtime.partition_workers}",
            f"Rate group size: {self.runtime.rate_group_size}",
            f"Chunk target rows: {self.runtime.chunk_target_rows}",
            f"Sampling memory mode: {self.runtime.sampling_memory_mode}",
            (
                "Sampling auto low-memory packet threshold: "
                f"{self.runtime.sampling_auto_low_memory_packet_threshold}"
            ),
            f"Quick sample: {self.runtime.quick_sample}",
            f"Legacy distribution plots enabled: {self.runtime.enable_plots}",
            f"Progress bars: {self.runtime.progress_bars}",
            f"Resume enabled: {self.runtime.resume}",
            f"Memory budget (MiB): {self.runtime.memory_budget_mb}",
            f"Polars threads: {self.runtime.polars_threads}",
            f"GPU mode: {self.runtime.gpu_mode}",
            f"GPU targets: {', '.join(self.runtime.gpu_targets) if self.runtime.gpu_targets else '(none)'}",
            f"GPU fallback CPU: {self.runtime.gpu_fallback_cpu}",
        )


@dataclass(frozen=True)
class BatchDiscoveryConfig:
    """Dataset-root scanning settings."""

    datasets_root: Path
    dataset_glob: str = DEFAULT_DATASET_GLOB
    capture_glob: str = DEFAULT_CAPTURE_GLOB


@dataclass(frozen=True)
class BatchOutputConfig:
    """Root output locations for dataset-root execution."""

    staged_root: Path
    processed_root: Path
    results_root: Path


@dataclass(frozen=True)
class BatchConfig:
    """Top-level dataset-root execution configuration."""

    config_path: Path
    discovery: BatchDiscoveryConfig
    output: BatchOutputConfig
    methodology: MethodologyConfig
    sampling: SamplingConfig
    runtime: RuntimeConfig

    def summary_lines(self) -> tuple[str, ...]:
        """Render a concise summary for batch/runtime validation output."""

        return (
            f"Batch config: {self.config_path}",
            f"Datasets root: {self.discovery.datasets_root}",
            f"Dataset glob: {self.discovery.dataset_glob}",
            f"Capture glob: {self.discovery.capture_glob}",
            f"Metric version: {self.methodology.metric_version}",
            f"Flow key: {', '.join(self.methodology.flow_key_fields)}",
            f"Inactivity timeout: {self.methodology.inactivity_timeout_seconds}s",
            f"Duration cohort split: {self.methodology.duration_cohort_split_seconds}s",
            f"Sampling rates: {', '.join(f'1:{rate}' for rate in self.sampling.normalized_rates())}",
            f"Sampling method: {self.sampling.method}",
            f"Sampling bucket seconds: {self.sampling.bucket_seconds}",
            f"Quota rounding: {self.sampling.quota_rounding}",
            f"Packet selector: {self.sampling.selector}",
            f"Size basis: {self.methodology.size_basis}",
            f"Byte basis: {self.methodology.byte_basis}",
            f"Staged root: {self.output.staged_root}",
            f"Processed root: {self.output.processed_root}",
            f"Results root: {self.output.results_root}",
            f"Workers: {self.runtime.workers}",
            f"Rate workers: {self.runtime.rate_workers}",
            f"Partition workers: {self.runtime.partition_workers}",
            f"Rate group size: {self.runtime.rate_group_size}",
            f"Chunk target rows: {self.runtime.chunk_target_rows}",
            f"Sampling memory mode: {self.runtime.sampling_memory_mode}",
            (
                "Sampling auto low-memory packet threshold: "
                f"{self.runtime.sampling_auto_low_memory_packet_threshold}"
            ),
            f"Quick sample: {self.runtime.quick_sample}",
            f"Legacy distribution plots enabled: {self.runtime.enable_plots}",
            f"Progress bars: {self.runtime.progress_bars}",
            f"Resume enabled: {self.runtime.resume}",
            f"Memory budget (MiB): {self.runtime.memory_budget_mb}",
            f"Polars threads: {self.runtime.polars_threads}",
            f"GPU mode: {self.runtime.gpu_mode}",
            f"GPU targets: {', '.join(self.runtime.gpu_targets) if self.runtime.gpu_targets else '(none)'}",
            f"GPU fallback CPU: {self.runtime.gpu_fallback_cpu}",
        )


@dataclass(frozen=True)
class DatasetTemplateConfig:
    """Read-only template used to resolve per-dataset defaults."""

    config_path: Path
    dataset_glob: str = DEFAULT_DATASET_GLOB
    raw_glob: str = DEFAULT_CAPTURE_GLOB
    require_full_trace: bool = True
    capture_year_min: int = 2020
    preferred_capture_year_min: int = 2024


@dataclass(frozen=True)
class RunConfig:
    """Run-level controls for the canonical dataset-root entrypoint."""

    config_path: Path
    cache_root: Path
    results_root: Path
    methodology: MethodologyConfig
    sampling: SamplingConfig
    runtime: RuntimeConfig
    log_level: str = "INFO"


def load_pipeline_config(path: str | Path) -> PipelineConfig:
    """Load and validate a single-dataset pipeline configuration file."""

    config_path = Path(path).expanduser().resolve()
    raw_data = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw_data, dict):
        raise ConfigError("Top-level config must be a mapping.")

    base_dir = config_path.parent
    dataset_data = _get_section(raw_data, "dataset")
    output_data = _get_section(raw_data, "output")
    methodology_data = _get_section(raw_data, "methodology", required=False)
    sampling_data = _get_section(raw_data, "sampling", required=False)
    runtime_data = _get_section(raw_data, "runtime", required=False)

    dataset = DatasetConfig(
        dataset_id=_require_non_empty_string(dataset_data.get("dataset_id"), "dataset.dataset_id"),
        input_dir=_resolve_path(
            _require_non_empty_string(dataset_data.get("input_dir"), "dataset.input_dir"),
            base_dir,
        ),
        raw_glob=_optional_string(dataset_data.get("raw_glob"), "dataset.raw_glob", default="*"),
    )
    methodology = _build_methodology_config(methodology_data)
    sampling = _build_sampling_config(sampling_data)
    runtime = _build_runtime_config(runtime_data)
    _raise_if_removed_output_key(output_data, "cache_policy")
    output = _build_output_config(output_data, base_dir, dataset.dataset_id)

    return PipelineConfig(
        config_path=config_path,
        dataset=dataset,
        output=output,
        methodology=methodology,
        sampling=sampling,
        runtime=runtime,
    )


def load_batch_config(path: str | Path) -> BatchConfig:
    """Load and validate a dataset-root configuration file."""

    try:
        config_path = Path(path).expanduser().resolve()
        raw_data = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        if not isinstance(raw_data, dict):
            raise BatchConfigError("Top-level batch config must be a mapping.")

        base_dir = config_path.parent
        discovery_data = _get_section(raw_data, "discovery")
        output_data = _get_section(raw_data, "output")
        methodology_data = _get_section(raw_data, "methodology", required=False)
        sampling_data = _get_section(raw_data, "sampling", required=False)
        runtime_data = _get_section(raw_data, "runtime", required=False)

        discovery = BatchDiscoveryConfig(
            datasets_root=_resolve_path(
                _require_non_empty_string(discovery_data.get("datasets_root"), "discovery.datasets_root"),
                base_dir,
            ),
            dataset_glob=_optional_string(
                discovery_data.get("dataset_glob"),
                "discovery.dataset_glob",
                default=DEFAULT_DATASET_GLOB,
            ),
            capture_glob=_optional_string(
                discovery_data.get("capture_glob"),
                "discovery.capture_glob",
                default=DEFAULT_CAPTURE_GLOB,
            ),
        )
        output = BatchOutputConfig(
            staged_root=_resolve_path(
                _optional_string(output_data.get("staged_root"), "output.staged_root", default="../cache/staged"),
                base_dir,
            ),
            processed_root=_resolve_path(
                _optional_string(output_data.get("processed_root"), "output.processed_root", default="../cache/processed"),
                base_dir,
            ),
            results_root=_resolve_path(
                _optional_string(output_data.get("results_root"), "output.results_root", default="../results"),
                base_dir,
            ),
        )
        _raise_if_removed_output_key(output_data, "cache_policy")

        return BatchConfig(
            config_path=config_path,
            discovery=discovery,
            output=output,
            methodology=_build_methodology_config(methodology_data),
            sampling=_build_sampling_config(sampling_data),
            runtime=_build_runtime_config(runtime_data),
        )
    except BatchConfigError:
        raise
    except ConfigError as exc:
        raise BatchConfigError(str(exc)) from exc


def load_dataset_template(path: str | Path) -> DatasetTemplateConfig:
    """Load the active dataset template."""

    config_path = Path(path).expanduser().resolve()
    raw_data = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw_data, dict):
        raise ConfigError("Top-level dataset template must be a mapping.")

    discovery_data = _get_section(raw_data, "discovery", required=False)
    defaults_data = _get_section(raw_data, "defaults", required=False)
    validation_data = _get_section(raw_data, "validation", required=False)

    return DatasetTemplateConfig(
        config_path=config_path,
        dataset_glob=_optional_string(
            discovery_data.get("dataset_glob"),
            "discovery.dataset_glob",
            default=DEFAULT_DATASET_GLOB,
        ),
        raw_glob=_optional_string(
            defaults_data.get("raw_glob"),
            "defaults.raw_glob",
            default=DEFAULT_CAPTURE_GLOB,
        ),
        require_full_trace=bool(validation_data.get("require_full_trace", True)),
        capture_year_min=_require_positive_int(
            validation_data.get("capture_year_min", 2020),
            "validation.capture_year_min",
        ),
        preferred_capture_year_min=_require_positive_int(
            validation_data.get("preferred_capture_year_min", 2024),
            "validation.preferred_capture_year_min",
        ),
    )


def load_run_config(path: str | Path) -> RunConfig:
    """Load the active run-level config."""

    config_path = Path(path).expanduser().resolve()
    raw_data = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw_data, dict):
        raise ConfigError("Top-level run config must be a mapping.")

    base_dir = config_path.parent
    output_data = _get_section(raw_data, "output", required=False)
    methodology_data = _get_section(raw_data, "methodology", required=False)
    sampling_data = _get_section(raw_data, "sampling", required=False)
    runtime_data = _get_section(raw_data, "runtime", required=False)
    logging_data = _get_section(raw_data, "logging", required=False)
    _raise_if_removed_output_key(output_data, "cache_policy")

    return RunConfig(
        config_path=config_path,
        cache_root=_resolve_path(
            _optional_string(output_data.get("cache_root"), "output.cache_root", default="../cache"),
            base_dir,
        ),
        results_root=_resolve_path(
            _optional_string(output_data.get("results_root"), "output.results_root", default="../results"),
            base_dir,
        ),
        methodology=_build_methodology_config(methodology_data),
        sampling=_build_sampling_config(sampling_data),
        runtime=_build_runtime_config(runtime_data),
        log_level=_optional_string(
            logging_data.get("level"),
            "logging.level",
            default="INFO",
        ),
    )


def build_batch_config_from_run_config(
    *,
    datasets_root: str | Path,
    run_config_path: str | Path,
    dataset_template_path: str | Path = DEFAULT_DATASET_TEMPLATE_PATH,
) -> tuple[BatchConfig, RunConfig, DatasetTemplateConfig]:
    """Resolve the active config pair into a dataset-root execution config."""

    run_config = load_run_config(run_config_path)
    dataset_template = load_dataset_template(dataset_template_path)

    return (
        BatchConfig(
            config_path=run_config.config_path,
            discovery=BatchDiscoveryConfig(
                datasets_root=Path(datasets_root).expanduser().resolve(),
                dataset_glob=dataset_template.dataset_glob,
                capture_glob=dataset_template.raw_glob,
            ),
            output=BatchOutputConfig(
                staged_root=run_config.cache_root / "staged",
                processed_root=run_config.cache_root / "processed",
                results_root=run_config.results_root,
            ),
            methodology=run_config.methodology,
            sampling=run_config.sampling,
            runtime=run_config.runtime,
        ),
        run_config,
        dataset_template,
    )


def build_resolved_dataset_snapshot(
    *,
    pipeline_config: PipelineConfig,
    capture_files: tuple[Path, ...],
    dataset_template: DatasetTemplateConfig,
    run_config: RunConfig,
) -> dict[str, Any]:
    """Build a persisted dataset-scoped config snapshot for provenance."""

    from .artifacts import build_artifact_paths

    artifact_paths = build_artifact_paths(pipeline_config)
    return {
        "dataset_id": pipeline_config.dataset.dataset_id,
        "dataset_dir": str(pipeline_config.dataset.input_dir),
        "capture_files": [str(path) for path in capture_files],
        "raw_glob": pipeline_config.dataset.raw_glob,
        "results_meta_dir": str(artifact_paths.results_meta_dir),
        "results_tables_dir": str(artifact_paths.results_tables_dir),
        "results_plots_dir": str(artifact_paths.results_plots_dir),
        "results_logs_dir": str(artifact_paths.results_logs_dir),
        "cache_staged_dir": str(artifact_paths.staged_dir),
        "cache_processed_dir": str(artifact_paths.processed_dir),
        "metric_version": pipeline_config.methodology.metric_version.value,
        "flow_key_fields": list(pipeline_config.methodology.flow_key_fields),
        "inactivity_timeout_seconds": pipeline_config.methodology.inactivity_timeout_seconds,
        "duration_cohort_split_seconds": pipeline_config.methodology.duration_cohort_split_seconds,
        "size_basis": pipeline_config.methodology.size_basis.value,
        "byte_basis": pipeline_config.methodology.byte_basis.value,
        "sampling_rates": list(pipeline_config.sampling.normalized_rates()),
        "sampling_method": pipeline_config.sampling.method.value,
        "sampling_bucket_seconds": pipeline_config.sampling.bucket_seconds,
        "quota_rounding": pipeline_config.sampling.quota_rounding.value,
        "selector": pipeline_config.sampling.selector.value,
        "workers": pipeline_config.runtime.workers,
        "rate_workers": pipeline_config.runtime.rate_workers,
        "partition_workers": pipeline_config.runtime.partition_workers,
        "rate_group_size": pipeline_config.runtime.rate_group_size,
        "chunk_target_rows": pipeline_config.runtime.chunk_target_rows,
        "sampling_memory_mode": pipeline_config.runtime.sampling_memory_mode.value,
        "sampling_auto_low_memory_packet_threshold": (
            pipeline_config.runtime.sampling_auto_low_memory_packet_threshold
        ),
        "quick_sample": pipeline_config.runtime.quick_sample,
        "enable_plots": pipeline_config.runtime.enable_plots,
        "progress_bars": pipeline_config.runtime.progress_bars,
        "resume": pipeline_config.runtime.resume,
        "memory_budget_mb": pipeline_config.runtime.memory_budget_mb,
        "polars_threads": pipeline_config.runtime.polars_threads,
        "gpu_mode": pipeline_config.runtime.gpu_mode.value,
        "gpu_targets": list(pipeline_config.runtime.gpu_targets),
        "gpu_fallback_cpu": pipeline_config.runtime.gpu_fallback_cpu,
        "log_level": run_config.log_level,
        "template": {
            "dataset_glob": dataset_template.dataset_glob,
            "raw_glob": dataset_template.raw_glob,
            "require_full_trace": dataset_template.require_full_trace,
            "capture_year_min": dataset_template.capture_year_min,
            "preferred_capture_year_min": dataset_template.preferred_capture_year_min,
        },
    }


def _build_methodology_config(raw_data: dict[str, Any]) -> MethodologyConfig:
    return MethodologyConfig(
        metric_version=_parse_metric_version(raw_data.get("metric_version", DEFAULT_METRIC_VERSION)),
        flow_key_fields=_parse_flow_key(raw_data.get("flow_key_fields", DEFAULT_FLOW_KEY_FIELDS)),
        inactivity_timeout_seconds=_require_positive_int(
            raw_data.get("inactivity_timeout_seconds", DEFAULT_INACTIVITY_TIMEOUT_SECONDS),
            "methodology.inactivity_timeout_seconds",
        ),
        duration_cohort_split_seconds=_require_positive_int(
            raw_data.get("duration_cohort_split_seconds", DEFAULT_DURATION_COHORT_SPLIT_SECONDS),
            "methodology.duration_cohort_split_seconds",
        ),
        size_basis=_parse_size_basis(raw_data.get("size_basis", DEFAULT_SIZE_BASIS)),
        byte_basis=_parse_byte_basis(raw_data.get("byte_basis", DEFAULT_BYTE_BASIS)),
    )


def _build_sampling_config(raw_data: dict[str, Any]) -> SamplingConfig:
    return SamplingConfig(
        rates=_parse_sampling_rates(raw_data.get("rates", DEFAULT_SAMPLING_RATES)),
        method=_parse_sampling_method(raw_data.get("method", DEFAULT_SAMPLING_METHOD)),
        bucket_seconds=_require_positive_int(
            raw_data.get("bucket_seconds", DEFAULT_SAMPLING_BUCKET_SECONDS),
            "sampling.bucket_seconds",
        ),
        quota_rounding=_parse_quota_rounding(
            raw_data.get("quota_rounding", DEFAULT_SAMPLING_QUOTA_ROUNDING)
        ),
        selector=_parse_packet_selector(raw_data.get("selector", DEFAULT_SAMPLING_SELECTOR)),
    )


def _build_runtime_config(raw_data: dict[str, Any]) -> RuntimeConfig:
    return RuntimeConfig(
        workers=_require_positive_int(raw_data.get("workers", 1), "runtime.workers"),
        rate_workers=_require_positive_int(
            raw_data.get("rate_workers", DEFAULT_RUNTIME_RATE_WORKERS),
            "runtime.rate_workers",
        ),
        partition_workers=_require_positive_int(
            raw_data.get("partition_workers", DEFAULT_RUNTIME_PARTITION_WORKERS),
            "runtime.partition_workers",
        ),
        rate_group_size=_require_positive_int(
            raw_data.get("rate_group_size", DEFAULT_RUNTIME_RATE_GROUP_SIZE),
            "runtime.rate_group_size",
        ),
        chunk_target_rows=_require_positive_int(
            raw_data.get("chunk_target_rows", DEFAULT_RUNTIME_CHUNK_TARGET_ROWS),
            "runtime.chunk_target_rows",
        ),
        sampling_memory_mode=_parse_sampling_memory_mode(
            raw_data.get("sampling_memory_mode", DEFAULT_SAMPLING_MEMORY_MODE)
        ),
        sampling_auto_low_memory_packet_threshold=_require_positive_int(
            raw_data.get(
                "sampling_auto_low_memory_packet_threshold",
                DEFAULT_RUNTIME_SAMPLING_AUTO_LOW_MEMORY_PACKET_THRESHOLD,
            ),
            "runtime.sampling_auto_low_memory_packet_threshold",
        ),
        quick_sample=_require_bool(raw_data.get("quick_sample", False), "runtime.quick_sample"),
        enable_plots=_require_bool(raw_data.get("enable_plots", False), "runtime.enable_plots"),
        progress_bars=_require_bool(raw_data.get("progress_bars", True), "runtime.progress_bars"),
        resume=_require_bool(raw_data.get("resume", True), "runtime.resume"),
        memory_budget_mb=_optional_positive_int(
            raw_data.get("memory_budget_mb", DEFAULT_RUNTIME_MEMORY_BUDGET_MB),
            "runtime.memory_budget_mb",
        ),
        polars_threads=_optional_positive_int(
            raw_data.get("polars_threads", DEFAULT_RUNTIME_POLARS_THREADS),
            "runtime.polars_threads",
        ),
        gpu_mode=_parse_gpu_mode(raw_data.get("gpu_mode", DEFAULT_GPU_MODE)),
        gpu_targets=_parse_string_tuple(raw_data.get("gpu_targets", ()), "runtime.gpu_targets"),
        gpu_fallback_cpu=_require_bool(
            raw_data.get("gpu_fallback_cpu", True),
            "runtime.gpu_fallback_cpu",
        ),
    )


def _raise_if_removed_output_key(output_data: dict[str, Any], key: str) -> None:
    if key in output_data:
        raise ConfigError(
            f"output.{key} has been removed. The pipeline now always persists atomic stage outputs."
        )


def _build_output_config(output_data: dict[str, Any], base_dir: Path, dataset_id: str) -> OutputConfig:
    default_results_root = Path("../results") / dataset_id
    return OutputConfig(
        staged_dir=_resolve_path(
            _optional_string(output_data.get("staged_dir"), "output.staged_dir", default="../cache/staged"),
            base_dir,
        ),
        processed_dir=_resolve_path(
            _optional_string(output_data.get("processed_dir"), "output.processed_dir", default="../cache/processed"),
            base_dir,
        ),
        results_meta_dir=_resolve_path(
            _optional_string(
                output_data.get("results_meta_dir"),
                "output.results_meta_dir",
                default=str(default_results_root / "meta"),
            ),
            base_dir,
        ),
        results_tables_dir=_resolve_path(
            _optional_string(
                output_data.get("results_tables_dir"),
                "output.results_tables_dir",
                default=str(default_results_root / "tables"),
            ),
            base_dir,
        ),
        results_plots_dir=_resolve_path(
            _optional_string(
                output_data.get("results_plots_dir"),
                "output.results_plots_dir",
                default=str(default_results_root / "plots"),
            ),
            base_dir,
        ),
        results_logs_dir=_resolve_path(
            _optional_string(
                output_data.get("results_logs_dir"),
                "output.results_logs_dir",
                default=str(default_results_root / "logs"),
            ),
            base_dir,
        ),
    )


def _get_section(raw_data: dict[str, Any], section: str, *, required: bool = True) -> dict[str, Any]:
    value = raw_data.get(section, {})
    if value is None and not required:
        return {}
    if not isinstance(value, dict):
        raise ConfigError(f"{section} must be a mapping.")
    if required and not value:
        raise ConfigError(f"{section} is required.")
    return value


def _resolve_path(value: str, base_dir: Path) -> Path:
    candidate = Path(value).expanduser()
    if not candidate.is_absolute():
        candidate = (base_dir / candidate).resolve()
    return candidate


def _parse_flow_key(value: Any) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)):
        raise ConfigError("methodology.flow_key_fields must be a list of field names.")
    fields = tuple(_require_non_empty_string(item, "methodology.flow_key_fields[]") for item in value)
    if len(fields) != len(set(fields)):
        raise ConfigError("methodology.flow_key_fields must not contain duplicates.")
    return fields


def _parse_size_basis(value: Any) -> SizeBasis:
    try:
        return SizeBasis(str(value))
    except ValueError as exc:
        raise ConfigError("methodology.size_basis must be one of packets, bytes, or both.") from exc


def _parse_metric_version(value: Any) -> MetricVersion:
    try:
        return MetricVersion(str(value))
    except ValueError as exc:
        raise ConfigError("methodology.metric_version must be v3_fragmentation.") from exc


def _parse_sampling_method(value: Any) -> SamplingMethod:
    try:
        return SamplingMethod(str(value))
    except ValueError as exc:
        raise ConfigError("sampling.method must be global_systematic.") from exc


def _parse_quota_rounding(value: Any) -> QuotaRounding:
    try:
        return QuotaRounding(str(value))
    except ValueError as exc:
        raise ConfigError("sampling.quota_rounding must be not_applicable.") from exc


def _parse_packet_selector(value: Any) -> PacketSelector:
    try:
        return PacketSelector(str(value))
    except ValueError as exc:
        raise ConfigError("sampling.selector must be first_packet_in_block.") from exc


def _parse_gpu_mode(value: Any) -> GpuMode:
    try:
        return GpuMode(str(value))
    except ValueError as exc:
        raise ConfigError("runtime.gpu_mode must be off or low_risk_only.") from exc


def _parse_sampling_memory_mode(value: Any) -> SamplingMemoryMode:
    try:
        return SamplingMemoryMode(str(value))
    except ValueError as exc:
        raise ConfigError("runtime.sampling_memory_mode must be one of standard, auto, or low_memory.") from exc


def _parse_byte_basis(value: Any) -> ByteBasis:
    if str(value) == "orig_len":
        return ByteBasis.WIRE_LEN
    try:
        return ByteBasis(str(value))
    except ValueError as exc:
        raise ConfigError("methodology.byte_basis must be one of: captured_len, wire_len, orig_len.") from exc


def _parse_sampling_rates(value: Any) -> tuple[int, ...]:
    if not isinstance(value, (list, tuple)):
        raise ConfigError("sampling.rates must be a list of integers expressed as X in 1:X.")
    rates = tuple(_require_positive_int(item, "sampling.rates[]") for item in value)
    if not rates:
        raise ConfigError("sampling.rates must include at least one rate.")
    return rates


def _require_non_empty_string(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{field_name} must be a non-empty string.")
    return value.strip()


def _optional_string(value: Any, field_name: str, *, default: str) -> str:
    if value is None:
        return default
    return _require_non_empty_string(value, field_name)


def _require_positive_int(value: Any, field_name: str) -> int:
    if not isinstance(value, int) or value <= 0:
        raise ConfigError(f"{field_name} must be a positive integer.")
    return value


def _optional_int(value: Any, field_name: str) -> int | None:
    if value is None:
        return None
    if not isinstance(value, int):
        raise ConfigError(f"{field_name} must be an integer when provided.")
    return value


def _optional_positive_int(value: Any, field_name: str) -> int | None:
    if value is None:
        return None
    return _require_positive_int(value, field_name)


def _parse_string_tuple(value: Any, field_name: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if not isinstance(value, (list, tuple)):
        raise ConfigError(f"{field_name} must be a list of strings.")
    return tuple(_require_non_empty_string(item, f"{field_name}[]") for item in value)


def _require_bool(value: Any, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{field_name} must be a boolean.")
    return value


__all__ = [
    "BatchConfig",
    "BatchConfigError",
    "BatchDiscoveryConfig",
    "BatchOutputConfig",
    "ConfigError",
    "DEFAULT_CAPTURE_GLOB",
    "DEFAULT_DATASET_GLOB",
    "DEFAULT_DATASET_TEMPLATE_PATH",
    "DEFAULT_RUN_CONFIG_PATH",
    "DatasetConfig",
    "DatasetTemplateConfig",
    "MethodologyConfig",
    "OutputConfig",
    "PipelineConfig",
    "RunConfig",
    "RuntimeConfig",
    "SamplingConfig",
    "build_batch_config_from_run_config",
    "build_resolved_dataset_snapshot",
    "load_batch_config",
    "load_dataset_template",
    "load_pipeline_config",
    "load_run_config",
]
