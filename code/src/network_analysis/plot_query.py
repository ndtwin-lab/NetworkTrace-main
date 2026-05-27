"""Plot-query preparation stage for the v3 authoritative metric tables."""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from pathlib import Path
import shutil

import polars as pl

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .constants import PREFERRED_TABULAR_FORMAT
from .types import ArtifactContract, ArtifactKind, ModuleName

PERCENTILE_BUCKET_COUNT = 100


@dataclass(frozen=True)
class PlotQueryDefinition:
    """Static metadata for one plot-query family."""

    plot_id: str
    title: str
    plot_kind: str
    x_label: str
    y_label: str
    per_rate: bool


PLOT_QUERY_DEFINITIONS = (
    PlotQueryDefinition(
        plot_id="short_flow_detection_rate",
        title="Short-flow detection rate vs sampling rate",
        plot_kind="rate_line",
        x_label="Sampling rate (1:X)",
        y_label="Short-flow detection rate",
        per_rate=False,
    ),
    PlotQueryDefinition(
        plot_id="long_flow_fragmentation_rate",
        title="Long-flow fragmentation rate vs sampling rate",
        plot_kind="rate_line",
        x_label="Sampling rate (1:X)",
        y_label="Long-flow fragmentation rate",
        per_rate=False,
    ),
    PlotQueryDefinition(
        plot_id="flow_duration_histogram",
        title="Sampled-flow duration distribution",
        plot_kind="histogram",
        x_label="Sampled flow duration (s)",
        y_label="Flow count",
        per_rate=True,
    ),
    PlotQueryDefinition(
        plot_id="byte_size_factor_histogram",
        title="Byte-size factor distribution",
        plot_kind="histogram",
        x_label="Flow byte size factor",
        y_label="Flow count",
        per_rate=True,
    ),
    PlotQueryDefinition(
        plot_id="post_flow_byte_sending_rate_factor_histogram",
        title="Post byte sending-rate factor distribution",
        plot_kind="histogram",
        x_label="Post flow byte sending rate factor",
        y_label="Flow count",
        per_rate=True,
    ),
    PlotQueryDefinition(
        plot_id="online_flow_byte_sending_rate_underestimation_factor_histogram",
        title="Online byte sending-rate underestimation factor distribution",
        plot_kind="histogram",
        x_label="Online flow byte sending rate underestimation factor",
        y_label="Flow count",
        per_rate=True,
    ),
    PlotQueryDefinition(
        plot_id="online_flow_byte_sending_rate_overestimation_factor_histogram",
        title="Online byte sending-rate overestimation factor distribution",
        plot_kind="histogram",
        x_label="Online flow byte sending rate overestimation factor",
        y_label="Flow count",
        per_rate=True,
    ),
    PlotQueryDefinition(
        plot_id="flow_distortion_cause_scatter",
        title="Flow distortion factors",
        plot_kind="scatter",
        x_label="Flow duration underestimation factor",
        y_label="Flow byte size factor",
        per_rate=True,
    ),
)

PLOT_QUERY_DEFINITIONS_BY_ID = {definition.plot_id: definition for definition in PLOT_QUERY_DEFINITIONS}

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.PLOT_QUERY,
    description="Materialise plot-specific parquet tables from the v3 coverage and fragment-metric outputs.",
    inputs=(
        "coverage_summary parquet",
        "sampled_fragment_metrics parquet",
        "plot selection",
    ),
    outputs=(
        ArtifactContract(
            name="plot_query",
            relative_path_template="results/{dataset_id}/tables/plot_query/",
            format=PREFERRED_TABULAR_FORMAT,
            description="Plot-specific derived parquet tables consumed by plotting.",
            kind=ArtifactKind.DIRECTORY,
        ),
    ),
    implemented=True,
)


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def run_module(config: PipelineConfig) -> Path:
    """Build plot-specific query tables from v3 coverage and fragment-metric tables."""

    artifact_paths = build_artifact_paths(config)
    if not artifact_paths.coverage_summary.exists():
        raise FileNotFoundError(
            f"Coverage summary is missing. Run {ModuleName.METRICS} first: {artifact_paths.coverage_summary}"
        )
    if not artifact_paths.sampled_fragment_metrics.exists():
        raise FileNotFoundError(
            f"Sampled fragment metrics are missing. Run {ModuleName.METRICS} first: {artifact_paths.sampled_fragment_metrics}"
        )

    shutil.rmtree(artifact_paths.plot_query_dir, ignore_errors=True)
    artifact_paths.plot_query_dir.mkdir(parents=True, exist_ok=True)

    coverage_summary = pl.read_parquet(artifact_paths.coverage_summary)
    sampled_fragment_metrics = pl.read_parquet(artifact_paths.sampled_fragment_metrics)
    sampling_rates = sorted(
        {
            *[int(value) for value in coverage_summary.get_column("sampling_rate").to_list()],
            *[int(value) for value in sampled_fragment_metrics.get_column("sampling_rate").to_list()],
        }
    )
    if not sampling_rates:
        raise ValueError("Plot query found no sampling rates in v3 outputs.")

    _write_query_frame(
        plot_query_path=artifact_paths.plot_query_dir / "short_flow_detection_rate.parquet",
        frame=_build_detection_rate_query_frame(
            dataset_id=config.dataset.dataset_id,
            coverage_summary=coverage_summary,
            cohort=f"short_le_{config.methodology.duration_cohort_split_seconds}s",
        ),
    )
    _write_query_frame(
        plot_query_path=artifact_paths.plot_query_dir / "long_flow_fragmentation_rate.parquet",
        frame=_build_fragmentation_rate_query_frame(
            dataset_id=config.dataset.dataset_id,
            coverage_summary=coverage_summary,
            cohort=f"long_gt_{config.methodology.duration_cohort_split_seconds}s",
        ),
    )

    for sampling_rate in sampling_rates:
        rate_dir = artifact_paths.plot_query_dir / f"{sampling_rate}x"
        rate_dir.mkdir(parents=True, exist_ok=True)
        rate_metrics = sampled_fragment_metrics.filter(pl.col("sampling_rate") == sampling_rate)
        _write_query_frame(
            plot_query_path=rate_dir / "flow_duration_histogram.parquet",
            frame=_build_value_histogram_query_frame(
                dataset_id=config.dataset.dataset_id,
                sampling_rate=sampling_rate,
                plot_id="flow_duration_histogram",
                metric_frame=rate_metrics,
                value_column="sampled_duration_seconds",
                size_basis="bytes",
            ),
        )
        _write_query_frame(
            plot_query_path=rate_dir / "byte_size_factor_histogram.parquet",
            frame=_build_value_histogram_query_frame(
                dataset_id=config.dataset.dataset_id,
                sampling_rate=sampling_rate,
                plot_id="byte_size_factor_histogram",
                metric_frame=rate_metrics,
                value_column="flow_byte_size_factor",
                size_basis="bytes",
            ),
        )
        _write_query_frame(
            plot_query_path=rate_dir / "post_flow_byte_sending_rate_factor_histogram.parquet",
            frame=_build_value_histogram_query_frame(
                dataset_id=config.dataset.dataset_id,
                sampling_rate=sampling_rate,
                plot_id="post_flow_byte_sending_rate_factor_histogram",
                metric_frame=rate_metrics,
                value_column="post_flow_byte_sending_rate_factor",
                size_basis="bytes",
            ),
        )
        _write_query_frame(
            plot_query_path=rate_dir / "online_flow_byte_sending_rate_underestimation_factor_histogram.parquet",
            frame=_build_value_histogram_query_frame(
                dataset_id=config.dataset.dataset_id,
                sampling_rate=sampling_rate,
                plot_id="online_flow_byte_sending_rate_underestimation_factor_histogram",
                metric_frame=rate_metrics,
                value_column="online_flow_byte_sending_rate_underestimation_factor",
                size_basis="bytes",
            ),
        )
        _write_query_frame(
            plot_query_path=rate_dir / "online_flow_byte_sending_rate_overestimation_factor_histogram.parquet",
            frame=_build_value_histogram_query_frame(
                dataset_id=config.dataset.dataset_id,
                sampling_rate=sampling_rate,
                plot_id="online_flow_byte_sending_rate_overestimation_factor_histogram",
                metric_frame=rate_metrics,
                value_column="online_flow_byte_sending_rate_overestimation_factor",
                size_basis="bytes",
            ),
        )
        _write_query_frame(
            plot_query_path=rate_dir / "flow_distortion_cause_scatter.parquet",
            frame=_build_scatter_query_frame(
                dataset_id=config.dataset.dataset_id,
                sampling_rate=sampling_rate,
                plot_id="flow_distortion_cause_scatter",
                metric_frame=rate_metrics,
                x_column="flow_duration_underestimation_factor",
                y_column="flow_byte_size_factor",
                size_basis="bytes",
            ),
        )

    return artifact_paths.plot_query_dir


def discover_saved_plot_query_datasets(results_root: Path) -> tuple[str, ...]:
    """Return dataset ids that have saved plot-query parquet tables."""

    if not results_root.exists():
        return ()
    datasets: list[str] = []
    for dataset_dir in sorted(path for path in results_root.iterdir() if path.is_dir()):
        plot_query_dir = dataset_dir / "tables" / "plot_query"
        if plot_query_dir.exists():
            datasets.append(dataset_dir.name)
    return tuple(datasets)


def _build_detection_rate_query_frame(
    *,
    dataset_id: str,
    coverage_summary: pl.DataFrame,
    cohort: str,
) -> pl.DataFrame:
    detection_rows = coverage_summary.filter(
        (pl.col("aggregate_name") == "flow_detection_rate")
        & (pl.col("duration_cohort") == cohort)
    )
    grouped = (
        detection_rows.group_by("sampling_rate")
        .agg(
            pl.col("complete_flow_count").sum().cast(pl.Int64).alias("baseline_flow_count"),
            pl.col("numerator").sum().cast(pl.Int64).alias("detected_flow_count"),
        )
        .with_columns(
            pl.when(pl.col("baseline_flow_count") > 0)
            .then(pl.col("detected_flow_count") / pl.col("baseline_flow_count"))
            .otherwise(None)
            .cast(pl.Float64)
            .alias("value")
        )
        .sort("sampling_rate")
    )
    return grouped.select(
        pl.lit(dataset_id).alias("dataset_id"),
        pl.lit("short_flow_detection_rate").alias("plot_id"),
        pl.lit("rate_line").alias("plot_kind"),
        "sampling_rate",
        "value",
        "baseline_flow_count",
        "detected_flow_count",
    )


def _build_fragmentation_rate_query_frame(
    *,
    dataset_id: str,
    coverage_summary: pl.DataFrame,
    cohort: str,
) -> pl.DataFrame:
    grouped = (
        coverage_summary.filter(
            (pl.col("aggregate_name") == "flow_fragmentation_rate")
            & (pl.col("duration_cohort") == cohort)
        )
        .group_by("sampling_rate")
        .agg(
            pl.col("complete_flow_count").sum().cast(pl.Int64).alias("baseline_flow_count"),
            pl.col("sampled_fragment_count").sum().cast(pl.Int64).alias("fragment_count"),
            pl.col("detected_complete_flow_count").sum().cast(pl.Int64).alias("detected_flow_count"),
        )
        .with_columns(
            pl.when(pl.col("baseline_flow_count") > 0)
            .then(pl.col("fragment_count") / pl.col("baseline_flow_count"))
            .otherwise(None)
            .cast(pl.Float64)
            .alias("value")
        )
        .sort("sampling_rate")
    )
    return grouped.select(
        pl.lit(dataset_id).alias("dataset_id"),
        pl.lit("long_flow_fragmentation_rate").alias("plot_id"),
        pl.lit("rate_line").alias("plot_kind"),
        "sampling_rate",
        "value",
        "baseline_flow_count",
        "detected_flow_count",
    )


def _build_value_histogram_query_frame(
    *,
    dataset_id: str,
    sampling_rate: int,
    plot_id: str,
    metric_frame: pl.DataFrame,
    value_column: str,
    size_basis: str,
    value_multiplier: float = 1.0,
) -> pl.DataFrame:
    definition = PLOT_QUERY_DEFINITIONS_BY_ID[plot_id]
    defined_values = [
        float(value) * value_multiplier
        for value in metric_frame.get_column(value_column).drop_nulls().to_list()
    ]
    if not defined_values:
        return _empty_histogram_query_frame(plot_id=plot_id, sampling_rate=sampling_rate, size_basis=size_basis)

    bin_edges = _histogram_bin_edges(defined_values)
    counts = [0.0] * (len(bin_edges) - 1)
    for value in defined_values:
        if value == bin_edges[-1]:
            bucket_index = len(bin_edges) - 2
        else:
            bucket_index = bisect_right(bin_edges, value) - 1
            bucket_index = min(max(bucket_index, 0), len(bin_edges) - 2)

        counts[bucket_index] += 1.0

    bins_frame = pl.DataFrame(
        {
            "bin_index": list(range(1, len(bin_edges))),
            "bin_start": bin_edges[:-1],
            "bin_end": bin_edges[1:],
            "value": counts,
        }
    )
    histogram = (
        bins_frame.with_columns(
            pl.lit(dataset_id).alias("dataset_id"),
            pl.lit(plot_id).alias("plot_id"),
            pl.lit(definition.plot_kind).alias("plot_kind"),
            pl.lit(sampling_rate).cast(pl.Int64).alias("sampling_rate"),
            pl.lit(len(defined_values)).cast(pl.Int64).alias("defined_flow_count"),
            pl.lit(size_basis).alias("size_basis"),
        )
        .select(
            "dataset_id",
            "plot_id",
            "plot_kind",
            "sampling_rate",
            "bin_index",
            "bin_start",
            "bin_end",
            "value",
            "defined_flow_count",
            "size_basis",
        )
    )
    return histogram


def _histogram_bin_edges(metric_values: list[float]) -> list[float]:
    if not metric_values:
        return [0.0, 1.0]

    minimum_value = min(metric_values)
    maximum_value = max(metric_values)
    if minimum_value == maximum_value:
        step = 1.0 if minimum_value == 0 else abs(minimum_value) * 0.01 or 1.0
        return [minimum_value, minimum_value + step]

    step = (maximum_value - minimum_value) / PERCENTILE_BUCKET_COUNT
    return [minimum_value + (step * index) for index in range(PERCENTILE_BUCKET_COUNT)] + [maximum_value]


def _build_scatter_query_frame(
    *,
    dataset_id: str,
    sampling_rate: int,
    plot_id: str,
    metric_frame: pl.DataFrame,
    x_column: str,
    y_column: str,
    size_basis: str,
) -> pl.DataFrame:
    definition = PLOT_QUERY_DEFINITIONS_BY_ID[plot_id]
    valid_points = metric_frame.select(
        pl.col(x_column).alias("x_value"),
        pl.col(y_column).alias("y_value"),
    ).drop_nulls()
    if valid_points.is_empty():
        return _empty_scatter_query_frame(plot_id=plot_id, sampling_rate=sampling_rate, size_basis=size_basis)
    return valid_points.with_columns(
        pl.lit(dataset_id).alias("dataset_id"),
        pl.lit(plot_id).alias("plot_id"),
        pl.lit(definition.plot_kind).alias("plot_kind"),
        pl.lit(sampling_rate).cast(pl.Int64).alias("sampling_rate"),
        pl.lit(valid_points.height).cast(pl.Int64).alias("defined_flow_count"),
        pl.lit(size_basis).alias("size_basis"),
    ).select(
        "dataset_id",
        "plot_id",
        "plot_kind",
        "sampling_rate",
        "x_value",
        "y_value",
        "defined_flow_count",
        "size_basis",
    )


def _empty_histogram_query_frame(*, plot_id: str, sampling_rate: int, size_basis: str) -> pl.DataFrame:
    bin_edges = [float(index) for index in range(PERCENTILE_BUCKET_COUNT + 1)]
    return pl.DataFrame(
        {
            "dataset_id": [],
            "plot_id": [],
            "plot_kind": [],
            "sampling_rate": [],
            "bin_index": [],
            "bin_start": [],
            "bin_end": [],
            "value": [],
            "defined_flow_count": [],
            "size_basis": [],
        },
        schema={
            "dataset_id": pl.Utf8,
            "plot_id": pl.Utf8,
            "plot_kind": pl.Utf8,
            "sampling_rate": pl.Int64,
            "bin_index": pl.Int64,
            "bin_start": pl.Float64,
            "bin_end": pl.Float64,
            "value": pl.Float64,
            "defined_flow_count": pl.Int64,
            "size_basis": pl.Utf8,
        },
    )


def _empty_scatter_query_frame(*, plot_id: str, sampling_rate: int, size_basis: str) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "dataset_id": [],
            "plot_id": [],
            "plot_kind": [],
            "sampling_rate": [],
            "x_value": [],
            "y_value": [],
            "defined_flow_count": [],
            "size_basis": [],
        },
        schema={
            "dataset_id": pl.Utf8,
            "plot_id": pl.Utf8,
            "plot_kind": pl.Utf8,
            "sampling_rate": pl.Int64,
            "x_value": pl.Float64,
            "y_value": pl.Float64,
            "defined_flow_count": pl.Int64,
            "size_basis": pl.Utf8,
        },
    )


def _write_query_frame(*, plot_query_path: Path, frame: pl.DataFrame) -> None:
    plot_query_path.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(plot_query_path)
