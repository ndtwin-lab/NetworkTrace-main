"""Build auxiliary context tables for conditional metric summaries."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
import sys

import polars as pl

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"

if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))


DETECTION_AGGREGATES = {
    "flow_detection_rate",
    "long_flow_detection_rate",
}


@dataclass(frozen=True)
class MetricDefinition:
    metric_name: str
    metric_family: str
    factor_direction: str
    value_column: str


METRIC_DEFINITIONS = (
    MetricDefinition(
        metric_name="flow_duration_underestimation_factor",
        metric_family="flow_duration",
        factor_direction="under",
        value_column="flow_duration_underestimation_factor",
    ),
    MetricDefinition(
        metric_name="flow_byte_size_underestimation_factor",
        metric_family="flow_byte_size",
        factor_direction="under",
        value_column="flow_byte_size_underestimation_factor",
    ),
    MetricDefinition(
        metric_name="flow_byte_size_overestimation_factor",
        metric_family="flow_byte_size",
        factor_direction="over",
        value_column="flow_byte_size_overestimation_factor",
    ),
    MetricDefinition(
        metric_name="post_flow_byte_sending_rate_underestimation_factor",
        metric_family="post_flow_byte_sending_rate",
        factor_direction="under",
        value_column="post_flow_byte_sending_rate_underestimation_factor",
    ),
    MetricDefinition(
        metric_name="post_flow_byte_sending_rate_overestimation_factor",
        metric_family="post_flow_byte_sending_rate",
        factor_direction="over",
        value_column="post_flow_byte_sending_rate_overestimation_factor",
    ),
    MetricDefinition(
        metric_name="online_flow_byte_sending_rate_underestimation_factor",
        metric_family="online_flow_byte_sending_rate",
        factor_direction="under",
        value_column="online_flow_byte_sending_rate_underestimation_factor",
    ),
    MetricDefinition(
        metric_name="online_flow_byte_sending_rate_overestimation_factor",
        metric_family="online_flow_byte_sending_rate",
        factor_direction="over",
        value_column="online_flow_byte_sending_rate_overestimation_factor",
    ),
)

METRIC_DEFINITION_SCHEMA = {
    "metric_name": pl.Utf8,
    "metric_family": pl.Utf8,
    "factor_direction": pl.Utf8,
    "value_column": pl.Utf8,
}

FRAGMENT_STATS_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "duration_cohort": pl.Utf8,
    "metric_name": pl.Utf8,
    "factor_median": pl.Float64,
    "factor_p75": pl.Float64,
    "factor_p90": pl.Float64,
    "factor_p95": pl.Float64,
    "factor_p99": pl.Float64,
    "factor_max": pl.Float64,
    "contributing_complete_byte_median": pl.Float64,
    "contributing_complete_byte_p95": pl.Float64,
    "contributing_complete_byte_p99": pl.Float64,
    "contributing_complete_byte_max": pl.Float64,
    "contributing_complete_duration_median": pl.Float64,
    "contributing_complete_duration_p95": pl.Float64,
    "contributing_complete_duration_max": pl.Float64,
    "observed_sampled_byte_median": pl.Float64,
    "observed_sampled_byte_p95": pl.Float64,
    "scaled_sampled_byte_median": pl.Float64,
    "scaled_sampled_byte_p95": pl.Float64,
}

CONTEXT_SUMMARY_SCHEMA = {
    "dataset_id": pl.Utf8,
    "sampling_rate": pl.Int64,
    "duration_cohort": pl.Utf8,
    "metric_name": pl.Utf8,
    "metric_family": pl.Utf8,
    "factor_direction": pl.Utf8,
    "baseline_flow_count": pl.Int64,
    "detected_complete_flow_count": pl.Int64,
    "flow_detection_rate": pl.Float64,
    "sampled_fragment_count": pl.Int64,
    "metric_defined_count": pl.Int64,
    "defined_share_of_baseline": pl.Float64,
    "defined_share_of_detected": pl.Float64,
    "defined_share_of_sampled_fragments": pl.Float64,
    "factor_mean": pl.Float64,
    "factor_stddev": pl.Float64,
    "factor_median": pl.Float64,
    "factor_p75": pl.Float64,
    "factor_p90": pl.Float64,
    "factor_p95": pl.Float64,
    "factor_p99": pl.Float64,
    "factor_max": pl.Float64,
    "contributing_complete_byte_median": pl.Float64,
    "contributing_complete_byte_p95": pl.Float64,
    "contributing_complete_byte_p99": pl.Float64,
    "contributing_complete_byte_max": pl.Float64,
    "contributing_complete_duration_median": pl.Float64,
    "contributing_complete_duration_p95": pl.Float64,
    "contributing_complete_duration_max": pl.Float64,
    "observed_sampled_byte_median": pl.Float64,
    "observed_sampled_byte_p95": pl.Float64,
    "scaled_sampled_byte_median": pl.Float64,
    "scaled_sampled_byte_p95": pl.Float64,
}


@dataclass(frozen=True)
class ContextInputPaths:
    coverage_summary: Path
    metric_summary: Path
    sampled_fragment_metrics: Path
    ground_truth_overview: Path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="build-metric-context-summary",
        description="Build auxiliary context summaries from saved metric parquet artifacts.",
    )
    parser.add_argument("--dataset-id", required=True, help="Dataset id, for example mawi.")
    parser.add_argument(
        "--results-root",
        type=Path,
        default=REPO_ROOT / "results",
        help="Results root containing <dataset-id>/tables/.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        help="Directory for context outputs. Defaults to <results-root>/<dataset-id>/tables/.",
    )
    return parser


def build_metric_context_summary(
    *,
    dataset_id: str,
    results_root: Path,
    output_dir: Path | None = None,
) -> tuple[Path, Path]:
    """Build Parquet and Markdown context summaries for a saved dataset."""

    table_dir = results_root / dataset_id / "tables"
    paths = ContextInputPaths(
        coverage_summary=table_dir / f"{dataset_id}_coverage_summary.parquet",
        metric_summary=table_dir / f"{dataset_id}_metric_summary.parquet",
        sampled_fragment_metrics=table_dir / f"{dataset_id}_sampled_fragment_metrics.parquet",
        ground_truth_overview=table_dir / f"{dataset_id}_ground_truth_overview.parquet",
    )
    _validate_inputs(paths)

    output_base = output_dir or table_dir
    output_base.mkdir(parents=True, exist_ok=True)
    parquet_path = output_base / f"{dataset_id}_metric_context_summary.parquet"
    markdown_path = output_base / f"{dataset_id}_metric_context_summary.md"

    context = _build_context_frame(
        dataset_id=dataset_id,
        coverage_summary_path=paths.coverage_summary,
        metric_summary_path=paths.metric_summary,
        sampled_fragment_metrics_path=paths.sampled_fragment_metrics,
    )
    context.write_parquet(parquet_path)
    markdown_path.write_text(
        _render_markdown_summary(
            dataset_id=dataset_id,
            context=context,
            ground_truth_overview_path=paths.ground_truth_overview,
        ),
        encoding="utf-8",
    )
    return parquet_path, markdown_path


def _validate_inputs(paths: ContextInputPaths) -> None:
    for label, path in (
        ("coverage summary", paths.coverage_summary),
        ("metric summary", paths.metric_summary),
        ("sampled fragment metrics", paths.sampled_fragment_metrics),
        ("ground truth overview", paths.ground_truth_overview),
    ):
        if not path.exists():
            raise FileNotFoundError(f"Missing {label}: {path}")


def _build_context_frame(
    *,
    dataset_id: str,
    coverage_summary_path: Path,
    metric_summary_path: Path,
    sampled_fragment_metrics_path: Path,
) -> pl.DataFrame:
    metric_summary = pl.read_parquet(metric_summary_path)
    coverage_summary = pl.read_parquet(coverage_summary_path)
    definitions = _metric_definitions_frame()
    _validate_metric_names(metric_summary, definitions)

    coverage_context = _build_coverage_context(coverage_summary)
    fragment_stats = _build_fragment_stats(sampled_fragment_metrics_path)

    context = (
        metric_summary.join(definitions, on="metric_name", how="inner")
        .rename(
            {
                "defined_count": "metric_defined_count",
                "mean": "factor_mean",
                "stddev": "factor_stddev",
            }
        )
        .join(coverage_context, on=["dataset_id", "sampling_rate", "duration_cohort"], how="left")
        .join(fragment_stats, on=["dataset_id", "sampling_rate", "duration_cohort", "metric_name"], how="left")
        .with_columns(
            pl.when(pl.col("baseline_flow_count") > 0)
            .then(pl.col("metric_defined_count") / pl.col("baseline_flow_count"))
            .otherwise(None)
            .cast(pl.Float64)
            .alias("defined_share_of_baseline"),
            pl.when(pl.col("detected_complete_flow_count") > 0)
            .then(pl.col("metric_defined_count") / pl.col("detected_complete_flow_count"))
            .otherwise(None)
            .cast(pl.Float64)
            .alias("defined_share_of_detected"),
            pl.when(pl.col("sampled_fragment_count") > 0)
            .then(pl.col("metric_defined_count") / pl.col("sampled_fragment_count"))
            .otherwise(None)
            .cast(pl.Float64)
            .alias("defined_share_of_sampled_fragments"),
        )
    )
    context = _fill_rate_one_factor_quantiles(context)
    _fail_on_missing_coverage(dataset_id=dataset_id, context=context)
    return context.select(*CONTEXT_SUMMARY_SCHEMA).sort(
        ["sampling_rate", "duration_cohort", "metric_family", "factor_direction", "metric_name"]
    )


def _metric_definitions_frame() -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "metric_name": definition.metric_name,
                "metric_family": definition.metric_family,
                "factor_direction": definition.factor_direction,
                "value_column": definition.value_column,
            }
            for definition in METRIC_DEFINITIONS
        ],
        schema=METRIC_DEFINITION_SCHEMA,
        orient="row",
    )


def _validate_metric_names(metric_summary: pl.DataFrame, definitions: pl.DataFrame) -> None:
    known_names = set(definitions.get_column("metric_name").to_list())
    observed_names = set(metric_summary.get_column("metric_name").to_list())
    unknown_names = sorted(observed_names - known_names)
    if unknown_names:
        raise ValueError(f"Unsupported metric_summary metric_name value(s): {', '.join(unknown_names)}")


def _build_coverage_context(coverage_summary: pl.DataFrame) -> pl.DataFrame:
    return (
        coverage_summary.filter(pl.col("aggregate_name").is_in(DETECTION_AGGREGATES))
        .select(
            "dataset_id",
            "sampling_rate",
            "duration_cohort",
            pl.col("complete_flow_count").alias("baseline_flow_count"),
            "detected_complete_flow_count",
            pl.col("value").alias("flow_detection_rate"),
            "sampled_fragment_count",
        )
        .unique(subset=["dataset_id", "sampling_rate", "duration_cohort"], keep="first")
    )


def _build_fragment_stats(sampled_fragment_metrics_path: Path) -> pl.DataFrame:
    frames: list[pl.DataFrame] = []
    for definition in METRIC_DEFINITIONS:
        frame = _build_fragment_stats_for_metric(sampled_fragment_metrics_path, definition)
        if not frame.is_empty():
            frames.append(frame)
    if not frames:
        return pl.DataFrame(schema=FRAGMENT_STATS_SCHEMA)
    return pl.concat(frames, how="vertical").select(*FRAGMENT_STATS_SCHEMA)


def _build_fragment_stats_for_metric(
    sampled_fragment_metrics_path: Path,
    definition: MetricDefinition,
) -> pl.DataFrame:
    value = pl.col(definition.value_column).cast(pl.Float64)
    stats = (
        pl.scan_parquet(sampled_fragment_metrics_path)
        .filter(pl.col(definition.value_column).is_not_null())
        .group_by(["dataset_id", "sampling_rate", "duration_cohort"])
        .agg(
            value.median().alias("factor_median"),
            value.quantile(0.75, interpolation="linear").alias("factor_p75"),
            value.quantile(0.90, interpolation="linear").alias("factor_p90"),
            value.quantile(0.95, interpolation="linear").alias("factor_p95"),
            value.quantile(0.99, interpolation="linear").alias("factor_p99"),
            value.max().alias("factor_max"),
            pl.col("complete_byte_size").cast(pl.Float64).median().alias("contributing_complete_byte_median"),
            pl.col("complete_byte_size")
            .cast(pl.Float64)
            .quantile(0.95, interpolation="linear")
            .alias("contributing_complete_byte_p95"),
            pl.col("complete_byte_size")
            .cast(pl.Float64)
            .quantile(0.99, interpolation="linear")
            .alias("contributing_complete_byte_p99"),
            pl.col("complete_byte_size").cast(pl.Float64).max().alias("contributing_complete_byte_max"),
            pl.col("complete_duration_seconds")
            .cast(pl.Float64)
            .median()
            .alias("contributing_complete_duration_median"),
            pl.col("complete_duration_seconds")
            .cast(pl.Float64)
            .quantile(0.95, interpolation="linear")
            .alias("contributing_complete_duration_p95"),
            pl.col("complete_duration_seconds").cast(pl.Float64).max().alias("contributing_complete_duration_max"),
            pl.col("observed_sampled_byte_count").cast(pl.Float64).median().alias("observed_sampled_byte_median"),
            pl.col("observed_sampled_byte_count")
            .cast(pl.Float64)
            .quantile(0.95, interpolation="linear")
            .alias("observed_sampled_byte_p95"),
            pl.col("sampled_byte_size").cast(pl.Float64).median().alias("scaled_sampled_byte_median"),
            pl.col("sampled_byte_size")
            .cast(pl.Float64)
            .quantile(0.95, interpolation="linear")
            .alias("scaled_sampled_byte_p95"),
        )
        .with_columns(
            pl.lit(definition.metric_name).alias("metric_name"),
        )
        .collect()
    )
    if stats.is_empty():
        return pl.DataFrame(schema=FRAGMENT_STATS_SCHEMA)
    return stats.select(*FRAGMENT_STATS_SCHEMA)


def _fill_rate_one_factor_quantiles(context: pl.DataFrame) -> pl.DataFrame:
    fill_columns = ("factor_median", "factor_p75", "factor_p90", "factor_p95", "factor_p99", "factor_max")
    return context.with_columns(
        [
            pl.when((pl.col("sampling_rate") == 1) & (pl.col("metric_defined_count") > 0) & pl.col(column).is_null())
            .then(1.0)
            .otherwise(pl.col(column))
            .cast(pl.Float64)
            .alias(column)
            for column in fill_columns
        ]
    )


def _fail_on_missing_coverage(*, dataset_id: str, context: pl.DataFrame) -> None:
    missing = context.filter(pl.col("baseline_flow_count").is_null())
    if missing.is_empty():
        return
    pairs = (
        missing.select("sampling_rate", "duration_cohort")
        .unique()
        .sort(["sampling_rate", "duration_cohort"])
        .iter_rows()
    )
    labels = ", ".join(f"{sampling_rate}/{duration_cohort}" for sampling_rate, duration_cohort in pairs)
    raise ValueError(f"Coverage context is missing for dataset {dataset_id}: {labels}")


def _render_markdown_summary(
    *,
    dataset_id: str,
    context: pl.DataFrame,
    ground_truth_overview_path: Path,
) -> str:
    ground_truth = pl.read_parquet(ground_truth_overview_path).sort("metric_name")
    lines = [
        f"# {dataset_id} Metric Context Summary",
        "",
        "This report is derived from saved metric artifacts only. It does not rebuild packets, flows, or metrics.",
        "",
        "Short and long cohorts are duration based. The short cohort contains complete flows with duration <= 15 s.",
        "",
        "Conditional factor rows describe only sampled fragments that contributed to that factor direction.",
        "",
        "## Ground Truth Overview",
        "",
        "| Metric | Mean | Stddev | Median | P95 | Defined count |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in ground_truth.iter_rows(named=True):
        lines.append(
            "| "
            f"{row['metric_name']} | "
            f"{_fmt(row['mean'])} | "
            f"{_fmt(row['stddev'])} | "
            f"{_fmt(row['median'])} | "
            f"{_fmt(row['p95'])} | "
            f"{int(row['defined_count'])} |"
        )

    for cohort in context.get_column("duration_cohort").unique().sort().to_list():
        cohort_frame = context.filter(pl.col("duration_cohort") == cohort).sort(
            ["sampling_rate", "metric_family", "factor_direction", "metric_name"]
        )
        lines.extend(
            [
                "",
                f"## {cohort}",
                "",
                "| SR | Metric | Dir | Detect rate | Detected | Frags | Defined | "
                "Mean | Stddev | Median | P95 | P99 | Max | Cflow byte median | Cflow byte P95 |",
                "| ---: | --- | --- | ---: | ---: | ---: | ---: | "
                "---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for row in cohort_frame.iter_rows(named=True):
            lines.append(
                "| "
                f"1:{int(row['sampling_rate'])} | "
                f"{row['metric_name']} | "
                f"{row['factor_direction']} | "
                f"{_fmt(row['flow_detection_rate'])} | "
                f"{_fmt_int(row['detected_complete_flow_count'])} | "
                f"{_fmt_int(row['sampled_fragment_count'])} | "
                f"{_fmt_int(row['metric_defined_count'])} | "
                f"{_fmt(row['factor_mean'])} | "
                f"{_fmt(row['factor_stddev'])} | "
                f"{_fmt(row['factor_median'])} | "
                f"{_fmt(row['factor_p95'])} | "
                f"{_fmt(row['factor_p99'])} | "
                f"{_fmt(row['factor_max'])} | "
                f"{_fmt(row['contributing_complete_byte_median'])} | "
                f"{_fmt(row['contributing_complete_byte_p95'])} |"
            )
    lines.append("")
    return "\n".join(lines)


def _fmt(value: object) -> str:
    if value is None:
        return "NA"
    try:
        float_value = float(value)
    except (TypeError, ValueError):
        return str(value)
    if float_value != float_value:
        return "NA"
    return f"{float_value:.6g}"


def _fmt_int(value: object) -> str:
    if value is None:
        return "NA"
    return str(int(value))


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    parquet_path, markdown_path = build_metric_context_summary(
        dataset_id=args.dataset_id,
        results_root=args.results_root,
        output_dir=args.output_dir,
    )
    print(f"[metric-context] parquet -> {parquet_path}")
    print(f"[metric-context] markdown -> {markdown_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
