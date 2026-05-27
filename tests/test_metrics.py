"""Tests for v3 coverage, fragmentation, metric summaries, and plot-query outputs."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest

from network_analysis import flow_construction, fragment_mapping, metrics, plot_query, sampling, sampling_plan
from network_analysis.artifacts import build_artifact_paths
from network_analysis.config import load_pipeline_config


def test_metrics_emit_v3_coverage_fragment_and_summary_tables(tmp_path: Path) -> None:
    config_path = _write_config(tmp_path)
    config = load_pipeline_config(config_path)
    artifact_paths = build_artifact_paths(config)
    artifact_paths.processed_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.results_tables_dir.mkdir(parents=True, exist_ok=True)

    _run_v3_pipeline_up_to_metrics(config)

    (
        ground_truth_overview_path,
        complete_flow_coverage_path,
        coverage_summary_path,
        sampled_fragment_metrics_path,
        metric_summary_path,
        flow_analysis_values_path,
    ) = metrics.run_module(config)
    assert ground_truth_overview_path == artifact_paths.ground_truth_overview
    assert complete_flow_coverage_path == artifact_paths.complete_flow_coverage
    assert coverage_summary_path == artifact_paths.coverage_summary
    assert sampled_fragment_metrics_path == artifact_paths.sampled_fragment_metrics
    assert metric_summary_path == artifact_paths.metric_summary
    assert flow_analysis_values_path == artifact_paths.flow_analysis_values_txt

    ground_truth_overview = pl.read_parquet(ground_truth_overview_path).sort("metric_name")
    assert ground_truth_overview["metric_name"].to_list() == [
        "flow_byte_size",
        "flow_duration",
        "online_flow_byte_sending_rate",
        "post_flow_byte_sending_rate",
    ]
    duration_row = ground_truth_overview.filter(pl.col("metric_name") == "flow_duration").row(0, named=True)
    assert duration_row["mean"] == pytest.approx(10.5)
    assert duration_row["stddev"] == pytest.approx(13.4350288425)
    assert duration_row["median"] == pytest.approx(10.5)
    assert duration_row["p95"] == pytest.approx(19.05)
    assert duration_row["defined_count"] == 2

    byte_size_row = ground_truth_overview.filter(pl.col("metric_name") == "flow_byte_size").row(0, named=True)
    assert byte_size_row["mean"] == pytest.approx(4380.0)
    assert byte_size_row["stddev"] == pytest.approx(1018.233764909)
    assert byte_size_row["median"] == pytest.approx(4380.0)
    assert byte_size_row["p95"] == pytest.approx(5028.0)
    assert byte_size_row["defined_count"] == 2

    online_rate_row = ground_truth_overview.filter(
        pl.col("metric_name") == "online_flow_byte_sending_rate"
    ).row(0, named=True)
    assert online_rate_row["mean"] == pytest.approx(1036.428571429)
    assert online_rate_row["stddev"] == pytest.approx(1122.279484661)
    assert online_rate_row["median"] == pytest.approx(1036.428571429)
    assert online_rate_row["p95"] == pytest.approx(1750.642857143)
    assert online_rate_row["defined_count"] == 2

    post_rate_row = ground_truth_overview.filter(
        pl.col("metric_name") == "post_flow_byte_sending_rate"
    ).row(0, named=True)
    assert post_rate_row["mean"] == pytest.approx(1957.5)
    assert post_rate_row["stddev"] == pytest.approx(2407.69859408)
    assert post_rate_row["median"] == pytest.approx(1957.5)
    assert post_rate_row["p95"] == pytest.approx(3489.75)
    assert post_rate_row["defined_count"] == 2

    complete_flow_coverage = pl.read_parquet(complete_flow_coverage_path).sort(["sampling_rate", "complete_flow_id"])
    rate_one_coverage = complete_flow_coverage.filter(pl.col("sampling_rate") == 1)
    assert rate_one_coverage["detected_flag"].to_list() == [True, True, True]
    assert rate_one_coverage["sampled_fragment_count"].to_list() == [1, 1, 1]
    rate_two_coverage = complete_flow_coverage.filter(pl.col("sampling_rate") == 2)
    assert rate_two_coverage["complete_flow_id"].to_list() == [
        "fixture_trace-flow-000001",
        "fixture_trace-flow-000002",
        "fixture_trace-flow-000003",
    ]
    assert rate_two_coverage["duration_cohort"].to_list() == ["long_gt_15s", "short_le_15s", "short_le_15s"]
    assert rate_two_coverage["detected_flag"].to_list() == [True, False, True]
    assert rate_two_coverage["sampled_fragment_count"].to_list() == [1, 0, 1]

    coverage_summary = pl.read_parquet(coverage_summary_path).sort(
        ["sampling_rate", "duration_cohort", "aggregate_name"]
    )
    short_rate_two_detection = coverage_summary.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("aggregate_name") == "flow_detection_rate")
    ).row(0, named=True)
    assert short_rate_two_detection["numerator"] == 1
    assert short_rate_two_detection["denominator"] == 1
    assert short_rate_two_detection["value"] == pytest.approx(1.0)

    long_rate_two_fragmentation = coverage_summary.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "long_gt_15s")
        & (pl.col("aggregate_name") == "flow_fragmentation_rate")
    ).row(0, named=True)
    assert long_rate_two_fragmentation["numerator"] == 1
    assert long_rate_two_fragmentation["denominator"] == 1
    assert long_rate_two_fragmentation["value"] == pytest.approx(1.0)

    long_rate_two_sflow_fragmentation = coverage_summary.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "long_gt_15s")
        & (pl.col("aggregate_name") == "sflow_fragmentation_rate")
    ).row(0, named=True)
    assert long_rate_two_sflow_fragmentation["numerator"] == 1
    assert long_rate_two_sflow_fragmentation["denominator"] == 1
    assert long_rate_two_sflow_fragmentation["value"] == pytest.approx(1.0)

    long_rate_two_detection = coverage_summary.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "long_gt_15s")
        & (pl.col("aggregate_name") == "long_flow_detection_rate")
    ).row(0, named=True)
    assert long_rate_two_detection["numerator"] == 1
    assert long_rate_two_detection["denominator"] == 1
    assert long_rate_two_detection["value"] == pytest.approx(1.0)

    short_rate_one_size_over_prop = coverage_summary.filter(
        (pl.col("sampling_rate") == 1)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("aggregate_name") == "flow_byte_size_overestimation_proportion")
    ).row(0, named=True)
    assert short_rate_one_size_over_prop["numerator"] == 0
    assert short_rate_one_size_over_prop["denominator"] == 1
    assert short_rate_one_size_over_prop["value"] == pytest.approx(0.0)

    short_rate_two_online_under_prop = coverage_summary.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("aggregate_name") == "online_flow_byte_sending_rate_underestimation_proportion")
    ).row(0, named=True)
    assert short_rate_two_online_under_prop["numerator"] == 1
    assert short_rate_two_online_under_prop["denominator"] == 1
    assert short_rate_two_online_under_prop["value"] == pytest.approx(1.0)

    short_rate_two_online_over_prop = coverage_summary.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("aggregate_name") == "online_flow_byte_sending_rate_overestimation_proportion")
    ).row(0, named=True)
    assert short_rate_two_online_over_prop["numerator"] == 0
    assert short_rate_two_online_over_prop["denominator"] == 1
    assert short_rate_two_online_over_prop["value"] == pytest.approx(0.0)

    flow_fragment_mapping = pl.read_parquet(artifact_paths.flow_fragment_mapping)
    assert flow_fragment_mapping.filter(pl.col("sampling_rate") == 1).is_empty()

    sampled_fragment_metrics = pl.read_parquet(sampled_fragment_metrics_path).sort(
        ["sampling_rate", "complete_flow_id", "sampled_fragment_ordinal"]
    )
    assert sampled_fragment_metrics.filter(pl.col("sampling_rate") == 1).is_empty()
    rate_two_long_flow = sampled_fragment_metrics.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("complete_flow_id") == "fixture_trace-flow-000001")
    ).row(0, named=True)
    assert rate_two_long_flow["sampled_duration_seconds"] == pytest.approx(20.0)
    assert rate_two_long_flow["observed_sampled_byte_count"] == 3060
    assert rate_two_long_flow["sampled_byte_size"] == 6120
    assert rate_two_long_flow["complete_byte_size"] == 5100
    assert rate_two_long_flow["flow_byte_size_factor"] == pytest.approx(1.2)
    assert rate_two_long_flow["post_flow_byte_sending_rate_factor"] == pytest.approx(1.2)
    assert rate_two_long_flow["online_flow_byte_sending_rate_underestimation_factor"] is None
    assert rate_two_long_flow["online_flow_byte_sending_rate_overestimation_factor"] == pytest.approx(8.4)

    rate_two_short_detected = sampled_fragment_metrics.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("complete_flow_id") == "fixture_trace-flow-000003")
    ).row(0, named=True)
    assert rate_two_short_detected["sampled_duration_seconds"] == pytest.approx(1.0)
    assert rate_two_short_detected["observed_sampled_byte_count"] == 1820
    assert rate_two_short_detected["sampled_byte_size"] == 3640
    assert rate_two_short_detected["complete_byte_size"] == 3660
    assert rate_two_short_detected["flow_byte_size_factor"] == pytest.approx(0.9945355191)
    assert rate_two_short_detected["flow_duration_underestimation_factor"] == pytest.approx(1.0)
    assert rate_two_short_detected["post_flow_byte_sending_rate_factor"] == pytest.approx(0.9945355191)
    assert rate_two_short_detected["online_flow_byte_sending_rate_underestimation_factor"] == pytest.approx(
        0.9945355191
    )
    assert rate_two_short_detected["online_flow_byte_sending_rate_overestimation_factor"] is None

    metric_summary_frame = pl.read_parquet(metric_summary_path).sort(
        ["sampling_rate", "duration_cohort", "metric_name"]
    )
    short_rate_two_duration = metric_summary_frame.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("metric_name") == "flow_duration_underestimation_factor")
    ).row(0, named=True)
    assert short_rate_two_duration["mean"] == pytest.approx(1.0)
    assert short_rate_two_duration["defined_count"] == 1

    short_rate_one_size_under = metric_summary_frame.filter(
        (pl.col("sampling_rate") == 1)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("metric_name") == "flow_byte_size_underestimation_factor")
    ).row(0, named=True)
    assert short_rate_one_size_under["mean"] == pytest.approx(1.0)
    assert short_rate_one_size_under["stddev"] == pytest.approx(0.0)
    assert short_rate_one_size_under["defined_count"] == 1

    long_rate_two_duration = metric_summary_frame.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "long_gt_15s")
        & (pl.col("metric_name") == "flow_duration_underestimation_factor")
    ).row(0, named=True)
    assert long_rate_two_duration["mean"] == pytest.approx(1.0)
    assert long_rate_two_duration["defined_count"] == 1

    long_rate_two_online_under = metric_summary_frame.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "long_gt_15s")
        & (pl.col("metric_name") == "online_flow_byte_sending_rate_underestimation_factor")
    )
    assert long_rate_two_online_under.is_empty()

    short_rate_two_online_under = metric_summary_frame.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("metric_name") == "online_flow_byte_sending_rate_underestimation_factor")
    ).row(0, named=True)
    assert short_rate_two_online_under["mean"] == pytest.approx(0.9945355191)

    short_rate_two_online_over = metric_summary_frame.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("metric_name") == "online_flow_byte_sending_rate_overestimation_factor")
    )
    assert short_rate_two_online_over.is_empty()

    long_rate_one_online_over = metric_summary_frame.filter(
        (pl.col("sampling_rate") == 1)
        & (pl.col("duration_cohort") == "long_gt_15s")
        & (pl.col("metric_name") == "online_flow_byte_sending_rate_overestimation_factor")
    ).row(0, named=True)
    assert long_rate_one_online_over["mean"] == pytest.approx(1.0)
    assert long_rate_one_online_over["stddev"] == pytest.approx(0.0)
    assert long_rate_one_online_over["defined_count"] == 1

    values_text = flow_analysis_values_path.read_text(encoding="utf-8")
    assert "Sampling method: global_systematic" in values_text
    assert "Quota rounding: not_applicable" in values_text
    assert "Selector: first_packet_in_block" in values_text
    assert "Zero-duration sflow handling: exclude from subsequent analyses" in values_text
    assert "Ground truth overview (complete flows with duration > 0s)" in values_text
    assert "Flow duration mean: 10.500000" in values_text
    assert "Flow duration p95: 19.050000" in values_text
    assert "Flow byte size p95: 5028.000000" in values_text
    assert "Online flow byte sending rate mean: 1036.428571" in values_text
    assert "Online flow byte sending rate median: 1036.428571" in values_text
    assert "Post flow byte sending rate mean: 1957.500000" in values_text
    assert "Post flow byte sending rate p95: 3489.750000" in values_text
    assert "Flow detection rate: 1.000000" in values_text
    assert "Long flow fragmentation rate: 1.000000" in values_text
    assert "Sflow fragmentation rate: 1.000000" in values_text
    assert "Long flow detection rate: 1.000000" in values_text
    assert "Flow duration underestimation factor mean: 1.000000" in values_text
    assert "Online flow byte sending rate underestimation factor mean: 0.994536" in values_text
    assert "Online flow byte sending rate overestimation factor mean: NA" in values_text
    assert "Flow proportion with overestimated flow size: 1.000000" in values_text
    assert "Flow proportion with underestimated Post-Analysis Flow sending rate: 1.000000" in values_text
    assert "Flow proportion with underestimated Online-Per-Second Flow sending rate: 1.000000" in values_text
    assert "Flow proportion with overestimated Online-Per-Second Flow sending rate: 0.000000" in values_text


def test_post_flow_rate_factor_uses_second_aligned_durations() -> None:
    frame = pl.DataFrame(
        {
            "sampled_start_timestamp_us": [1_000_100],
            "sampled_end_timestamp_us": [2_900_000],
            "complete_start_timestamp_us": [1_000_100],
            "complete_end_timestamp_us": [3_900_000],
            "sampled_byte_size": [100],
            "complete_byte_size": [200],
        }
    ).with_columns(
        metrics._second_aligned_duration_seconds_expr(
            start_column="sampled_start_timestamp_us",
            end_column="sampled_end_timestamp_us",
        ).alias("sampled_duration_seconds"),
        metrics._second_aligned_duration_seconds_expr(
            start_column="complete_start_timestamp_us",
            end_column="complete_end_timestamp_us",
        ).alias("complete_duration_seconds"),
    )
    row = frame.select(
        "sampled_duration_seconds",
        "complete_duration_seconds",
        metrics._post_flow_byte_sending_rate_factor_expr().alias("post_rate_factor"),
    ).row(0, named=True)

    assert row["sampled_duration_seconds"] == pytest.approx(1.0)
    assert row["complete_duration_seconds"] == pytest.approx(2.0)
    assert row["post_rate_factor"] == pytest.approx(1.0)


def test_online_flow_rate_factor_averages_retained_seconds_before_bucket_classification() -> None:
    mapping = pl.DataFrame(
        {
            "sampled_flow_id": ["s1"],
            "complete_flow_id": ["c1"],
            "sampling_rate": [2],
            "complete_start_timestamp_us": [0],
            "complete_end_timestamp_us": [1_500_000],
        }
    )
    sampled_flows = pl.DataFrame(
        {
            "sampled_flow_id": ["s1"],
            "start_timestamp_us": [0],
            "end_timestamp_us": [1_500_000],
        }
    )
    complete_bytes_per_second = pl.DataFrame(
        {
            "complete_flow_id": ["c1", "c1"],
            "second_start_timestamp_us": [0, 1_000_000],
            "bytes_in_second": [10, 20],
        }
    )
    sampled_bytes_per_second = pl.DataFrame(
        {
            "sampled_flow_id": ["s1", "s1"],
            "second_start_timestamp_us": [0, 1_000_000],
            "bytes_in_second": [5, 10],
        }
    )

    row = metrics._build_online_flow_byte_rate_metrics(
        mapping=mapping,
        sampled_flows=sampled_flows,
        complete_bytes_per_second=complete_bytes_per_second,
        sampled_bytes_per_second=sampled_bytes_per_second,
        timeout_seconds=0,
    ).row(0, named=True)

    assert row["online_flow_byte_sending_rate_underestimation_factor"] is None
    assert row["online_flow_byte_sending_rate_overestimation_factor"] is None


def test_coverage_summary_distinguishes_flow_and_sflow_fragmentation_rates() -> None:
    source = pl.DataFrame(
        {
            "sampling_rate": [10, 10],
            "duration_cohort": ["long_gt_15s", "long_gt_15s"],
            "detected_flag": [True, False],
            "sampled_fragment_count": [2, 0],
        }
    )

    flow_fragmentation = metrics._aggregate_coverage_rows(
        source=source,
        dataset_id="fixture_trace",
        aggregate_name=metrics.FLOW_FRAGMENTATION_RATE_AGGREGATE,
    ).row(0, named=True)
    assert flow_fragmentation["numerator"] == 2
    assert flow_fragmentation["denominator"] == 2
    assert flow_fragmentation["value"] == pytest.approx(1.0)

    sflow_fragmentation = metrics._aggregate_coverage_rows(
        source=source,
        dataset_id="fixture_trace",
        aggregate_name=metrics.SFLOW_FRAGMENTATION_RATE_AGGREGATE,
    ).row(0, named=True)
    assert sflow_fragmentation["numerator"] == 2
    assert sflow_fragmentation["denominator"] == 1
    assert sflow_fragmentation["value"] == pytest.approx(2.0)

    long_detection = metrics._aggregate_coverage_rows(
        source=source,
        dataset_id="fixture_trace",
        aggregate_name=metrics.LONG_FLOW_DETECTION_RATE_AGGREGATE,
    ).row(0, named=True)
    assert long_detection["numerator"] == 1
    assert long_detection["denominator"] == 2
    assert long_detection["value"] == pytest.approx(0.5)


def test_metrics_summary_builders_stream_large_row_tables(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_pipeline_config(_write_config(tmp_path))
    coverage_path = tmp_path / "complete_flow_coverage.parquet"
    sampled_metrics_path = tmp_path / "sampled_fragment_metrics.parquet"
    coverage_summary_path = tmp_path / "coverage_summary.parquet"
    metric_summary_path = tmp_path / "metric_summary.parquet"

    pl.DataFrame(
        {
            "dataset_id": ["fixture_trace"] * 6,
            "sampling_rate": [1, 1, 2, 2, 2, 2],
            "complete_flow_id": ["f1", "f2", "f1", "f2", "f3", "f4"],
            "protocol": ["tcp"] * 6,
            "complete_packet_count": [1] * 6,
            "complete_byte_count": [100] * 6,
            "complete_duration_seconds": [1.0, 20.0, 1.0, 20.0, 20.0, 0.0],
            "duration_cohort": [
                "short_le_15s",
                "long_gt_15s",
                "short_le_15s",
                "long_gt_15s",
                "long_gt_15s",
                "short_le_15s",
            ],
            "detected_flag": [True, True, True, True, False, False],
            "sampled_fragment_count": [1, 1, 1, 2, 0, 0],
            "first_sampled_start_timestamp_us": [0, 0, 0, 0, None, None],
            "last_sampled_end_timestamp_us": [1, 1, 1, 1, None, None],
        },
        schema=metrics.COMPLETE_FLOW_COVERAGE_SCHEMA,
    ).write_parquet(coverage_path)
    pl.DataFrame(
        {
            "sampling_rate": [2, 2],
            "duration_cohort": ["short_le_15s", "long_gt_15s"],
            "flow_byte_size_overestimation_factor": [None, 1.2],
            "flow_byte_size_underestimation_factor": [0.8, None],
            "post_flow_byte_sending_rate_overestimation_factor": [1.4, None],
            "post_flow_byte_sending_rate_underestimation_factor": [None, 0.7],
            "online_flow_byte_sending_rate_overestimation_factor": [None, 1.3],
            "online_flow_byte_sending_rate_underestimation_factor": [0.9, None],
            "flow_duration_underestimation_factor": [1.0, 0.5],
        }
    ).write_parquet(sampled_metrics_path)

    def fail_scan_parquet(*args, **kwargs):
        raise AssertionError("summary builders must stream parquet batches instead of scanning full row tables")

    monkeypatch.setattr(metrics.pl, "scan_parquet", fail_scan_parquet)

    metrics._build_coverage_summary(
        config=config,
        dataset_id="fixture_trace",
        complete_flow_coverage_path=coverage_path,
        sampled_fragment_metrics_path=sampled_metrics_path,
        output_path=coverage_summary_path,
    )
    metrics._build_metric_summary(
        config=config,
        dataset_id="fixture_trace",
        complete_flow_coverage_path=coverage_path,
        sampled_fragment_metrics_path=sampled_metrics_path,
        output_path=metric_summary_path,
    )

    coverage_summary = pl.read_parquet(coverage_summary_path)
    long_rate_two_fragmentation = coverage_summary.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "long_gt_15s")
        & (pl.col("aggregate_name") == metrics.FLOW_FRAGMENTATION_RATE_AGGREGATE)
    ).row(0, named=True)
    assert long_rate_two_fragmentation["numerator"] == 2
    assert long_rate_two_fragmentation["denominator"] == 2

    metric_summary = pl.read_parquet(metric_summary_path)
    short_rate_two_duration = metric_summary.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("metric_name") == "flow_duration_underestimation_factor")
    ).row(0, named=True)
    assert short_rate_two_duration["mean"] == pytest.approx(1.0)
    assert short_rate_two_duration["defined_count"] == 1


def test_plot_query_reads_v3_tables_and_materialises_rate_line_histogram_and_scatter_tables(tmp_path: Path) -> None:
    config_path = _write_config(tmp_path)
    config = load_pipeline_config(config_path)
    artifact_paths = build_artifact_paths(config)
    artifact_paths.processed_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.results_tables_dir.mkdir(parents=True, exist_ok=True)

    _run_v3_pipeline_up_to_metrics(config)
    metrics.run_module(config)

    plot_query_path = plot_query.run_module(config)
    assert plot_query_path == artifact_paths.plot_query_dir

    short_detection_frame = pl.read_parquet(
        artifact_paths.plot_query_dir / "short_flow_detection_rate.parquet"
    ).sort("sampling_rate")
    assert short_detection_frame["value"].to_list() == pytest.approx([1.0, 1.0, 1.0])

    long_fragmentation_frame = pl.read_parquet(
        artifact_paths.plot_query_dir / "long_flow_fragmentation_rate.parquet"
    ).sort("sampling_rate")
    assert long_fragmentation_frame["value"].to_list() == pytest.approx([1.0, 1.0, 0.0])

    duration_histogram = pl.read_parquet(
        artifact_paths.plot_query_dir / "2x" / "flow_duration_histogram.parquet"
    ).sort("bin_index")
    assert duration_histogram["defined_flow_count"].unique().to_list() == [2]
    assert duration_histogram["value"].sum() == pytest.approx(2.0)
    assert int((duration_histogram["value"] > 0).sum()) == 2

    byte_size_histogram = pl.read_parquet(
        artifact_paths.plot_query_dir / "2x" / "byte_size_factor_histogram.parquet"
    )
    assert byte_size_histogram["size_basis"].unique().to_list() == ["bytes"]

    scatter_frame = pl.read_parquet(
        artifact_paths.plot_query_dir / "2x" / "flow_distortion_cause_scatter.parquet"
    ).sort(["x_value", "y_value"])
    assert scatter_frame.height == 2
    assert scatter_frame["x_value"].to_list() == pytest.approx([1.0, 1.0])
    assert scatter_frame["y_value"].to_list() == pytest.approx([0.9945355191, 1.2])
    assert scatter_frame["defined_flow_count"].unique().to_list() == [2]


def _run_v3_pipeline_up_to_metrics(config) -> None:
    artifact_paths = build_artifact_paths(config)
    pl.DataFrame(_packet_rows()).write_parquet(artifact_paths.packets)
    _write_packet_seconds(artifact_paths.packet_seconds)
    flow_construction.run_module(config)
    sampling_plan.run_module(config)
    sampling.run_module(config)
    fragment_mapping.run_module(config)


def _packet_rows() -> list[dict[str, object]]:
    base_ts = datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

    def packet_row(
        *,
        packet_index: int,
        seconds: int,
        captured_len: int,
        src_ip: str,
        dst_ip: str,
        src_port: int,
        dst_port: int,
        protocol: str,
    ) -> dict[str, object]:
        timestamp = base_ts + timedelta(seconds=seconds)
        return {
            "dataset_id": "fixture_trace",
            "source_discovery_index": 1,
            "source_member_index": 1,
            "source_file": "fixture.pcap",
            "packet_index": packet_index,
            "source_packet_index": packet_index,
            "timestamp_us": int(timestamp.timestamp() * 1_000_000),
            "timestamp": timestamp,
            "captured_len": captured_len,
            "wire_len": captured_len * 10,
            "protocol": protocol,
            "src_ip": src_ip,
            "dst_ip": dst_ip,
            "src_port": src_port,
            "dst_port": dst_port,
            "tcp_flags": "16" if protocol == "tcp" else None,
            "flow_eligible": True,
            "flow_ineligible_reason": None,
        }

    return [
        packet_row(packet_index=1, seconds=0, captured_len=100, src_ip="10.0.0.1", dst_ip="10.0.0.2", src_port=12345, dst_port=80, protocol="tcp"),
        packet_row(packet_index=2, seconds=0, captured_len=101, src_ip="10.0.0.1", dst_ip="10.0.0.2", src_port=12345, dst_port=80, protocol="tcp"),
        packet_row(packet_index=3, seconds=10, captured_len=102, src_ip="10.0.0.1", dst_ip="10.0.0.2", src_port=12345, dst_port=80, protocol="tcp"),
        packet_row(packet_index=4, seconds=20, captured_len=103, src_ip="10.0.0.1", dst_ip="10.0.0.2", src_port=12345, dst_port=80, protocol="tcp"),
        packet_row(packet_index=5, seconds=20, captured_len=104, src_ip="10.0.0.1", dst_ip="10.0.0.2", src_port=12345, dst_port=80, protocol="tcp"),
        packet_row(packet_index=6, seconds=25, captured_len=80, src_ip="10.0.0.3", dst_ip="10.0.0.4", src_port=5353, dst_port=53, protocol="udp"),
        packet_row(packet_index=7, seconds=30, captured_len=90, src_ip="10.0.0.5", dst_ip="10.0.0.6", src_port=4444, dst_port=443, protocol="tcp"),
        packet_row(packet_index=8, seconds=30, captured_len=91, src_ip="10.0.0.5", dst_ip="10.0.0.6", src_port=4444, dst_port=443, protocol="tcp"),
        packet_row(packet_index=9, seconds=31, captured_len=92, src_ip="10.0.0.5", dst_ip="10.0.0.6", src_port=4444, dst_port=443, protocol="tcp"),
        packet_row(packet_index=10, seconds=31, captured_len=93, src_ip="10.0.0.5", dst_ip="10.0.0.6", src_port=4444, dst_port=443, protocol="tcp"),
    ]


def _write_packet_seconds(path: Path) -> None:
    base_seconds = 1_704_067_200
    pl.DataFrame(
        {
            "dataset_id": ["fixture_trace"] * 6,
            "second_start_timestamp_us": [(base_seconds + second) * 1_000_000 for second in (0, 10, 20, 25, 30, 31)],
            "second_end_timestamp_us": [(base_seconds + second + 1) * 1_000_000 for second in (0, 10, 20, 25, 30, 31)],
            "packet_count": [2, 1, 2, 1, 2, 2],
            "flow_eligible_packet_count": [2, 1, 2, 1, 2, 2],
            "first_packet_index": [1, 3, 4, 6, 7, 9],
            "last_packet_index": [2, 3, 5, 6, 8, 10],
        }
    ).write_parquet(path)


def _write_config(tmp_path: Path) -> Path:
    config_path = tmp_path / "pipeline.yaml"
    config_path.write_text(
        f"""
dataset:
  dataset_id: fixture_trace
  input_dir: {tmp_path / "raw"}
  raw_glob: "*.pcap"

output:
  staged_dir: {tmp_path / "staged"}
  processed_dir: {tmp_path / "processed"}
  results_tables_dir: {tmp_path / "tables"}
  results_plots_dir: {tmp_path / "plots"}
  results_meta_dir: {tmp_path / "meta"}
  results_logs_dir: {tmp_path / "logs"}

methodology:
  flow_key_fields:
    - src_ip
    - dst_ip
    - src_port
    - dst_port
    - protocol
  inactivity_timeout_seconds: 15
  duration_cohort_split_seconds: 15
  size_basis: packets
  byte_basis: wire_len

sampling:
  rates:
    - 2
    - 3
  method: global_systematic
  quota_rounding: not_applicable
  selector: first_packet_in_block

runtime:
  workers: 1
  rate_workers: 1
  partition_workers: 1
  rate_group_size: 2
  chunk_target_rows: 1000
  enable_plots: false
  progress_bars: false
  memory_budget_mb: 20480
  polars_threads: 1
""".strip()
        + "\n",
        encoding="utf-8",
    )
    return config_path
