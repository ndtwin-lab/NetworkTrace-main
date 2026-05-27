"""Sampling-plan generation for deterministic global systematic packet sampling."""

from __future__ import annotations

from pathlib import Path

import polars as pl

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .constants import PREFERRED_TABULAR_FORMAT
from .logging import emit_runtime_event, progress_bar
from .types import ArtifactContract, ModuleName

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.SAMPLING_PLAN,
    description="Generate deterministic global first-of-N sampling metadata for each configured 1:X rate.",
    inputs=(
        "canonical packet table",
        "sampling rates",
        "packet selector",
    ),
    outputs=(
        ArtifactContract(
            name="sampling_plan",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_sampling_plan.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Per-rate global sampling metadata used by deterministic sampled-packet fanout.",
        ),
    ),
    implemented=True,
)

SAMPLING_PLAN_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "sampling_method": pl.Utf8,
    "quota_rounding": pl.Utf8,
    "selector": pl.Utf8,
    "counting_scope": pl.Utf8,
    "first_selected_packet_index": pl.Int64,
    "selection_stride": pl.Int64,
    "total_packet_count": pl.Int64,
    "sampled_packet_count": pl.Int64,
}


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def run_module(config: PipelineConfig) -> Path:
    """Materialize the global systematic sampling plan for every normalized sampling rate."""

    artifact_paths = build_artifact_paths(config)
    if not artifact_paths.packets.exists():
        raise FileNotFoundError(
            f"Canonical packet table is missing. Run {ModuleName.PACKET_EXTRACTION} first: {artifact_paths.packets}"
        )

    total_packet_count = _packet_extraction_manifest_total_packet_count(
        artifact_paths.packet_extraction_manifest,
        dataset_id=config.dataset.dataset_id,
    )
    if total_packet_count is None:
        total_packet_count = _row_count(artifact_paths.packets)
    if total_packet_count <= 0:
        raise ValueError("Sampling-plan generation found no packets in the canonical packet table.")

    artifact_paths.results_tables_dir.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, object]] = []
    with progress_bar(
        total=max(len(config.sampling.normalized_rates()), 1),
        desc=f"{config.dataset.dataset_id}: sampling plan",
        unit="rate",
        leave=False,
    ) as bar:
        for sampling_rate in config.sampling.normalized_rates():
            emit_runtime_event(
                f"[dataset {config.dataset.dataset_id}] sampling plan {sampling_rate}x starting"
            )
            rows.append(
                {
                    "dataset_id": config.dataset.dataset_id,
                    "sampling_rate": sampling_rate,
                    "sampling_method": config.sampling.method.value,
                    "quota_rounding": config.sampling.quota_rounding.value,
                    "selector": config.sampling.selector.value,
                    "counting_scope": "dataset_wide_packet_index",
                    "first_selected_packet_index": 1,
                    "selection_stride": sampling_rate,
                    "total_packet_count": total_packet_count,
                    "sampled_packet_count": _selected_packet_count(
                        total_packet_count=total_packet_count,
                        sampling_rate=sampling_rate,
                    ),
                }
            )
            bar.update(1)

    pl.DataFrame(rows, schema=SAMPLING_PLAN_SCHEMA, orient="row").write_parquet(artifact_paths.sampling_plan)
    return artifact_paths.sampling_plan


def _selected_packet_count(*, total_packet_count: int, sampling_rate: int) -> int:
    if sampling_rate <= 1:
        return total_packet_count
    quotient, remainder = divmod(total_packet_count, sampling_rate)
    return quotient + int(remainder > 0)


def _packet_extraction_manifest_total_packet_count(path: Path, *, dataset_id: str) -> int | None:
    if not path.exists():
        return None
    try:
        frame = pl.read_parquet(path)
    except Exception:
        return None
    if frame.is_empty() or "total_packets" not in frame.columns:
        return None
    row = frame.row(0, named=True)
    manifest_dataset_id = row.get("dataset_id")
    if manifest_dataset_id is not None and str(manifest_dataset_id) != dataset_id:
        raise ValueError(
            "Packet-extraction manifest dataset_id does not match the active dataset "
            f"({manifest_dataset_id!r} != {dataset_id!r})."
        )
    total_packets = row.get("total_packets")
    if total_packets is None:
        return None
    return int(total_packets)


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
