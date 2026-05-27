"""Tests for the standalone metric context summary report."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

import polars as pl
import pytest


SCRIPT_PATH = Path(__file__).resolve().parents[1] / "code" / "scripts" / "build_metric_context_summary.py"


def _load_script_module():
    spec = importlib.util.spec_from_file_location("build_metric_context_summary", SCRIPT_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_metric_context_summary_writes_context_outputs(tmp_path: Path) -> None:
    module = _load_script_module()
    table_dir = tmp_path / "results" / "fixture_trace" / "tables"
    table_dir.mkdir(parents=True)

    pl.DataFrame(
        {
            "dataset_id": ["fixture_trace", "fixture_trace", "fixture_trace"],
            "sampling_rate": [1, 2, 2],
            "duration_cohort": ["short_le_15s", "short_le_15s", "long_gt_15s"],
            "aggregate_name": ["flow_detection_rate", "flow_detection_rate", "long_flow_detection_rate"],
            "numerator": [2, 1, 1],
            "denominator": [2, 2, 2],
            "value": [1.0, 0.5, 0.5],
            "complete_flow_count": [2, 2, 2],
            "detected_complete_flow_count": [2, 1, 1],
            "sampled_fragment_count": [2, 3, 3],
        }
    ).write_parquet(table_dir / "fixture_trace_coverage_summary.parquet")
    pl.DataFrame(
        {
            "dataset_id": ["fixture_trace", "fixture_trace", "fixture_trace", "fixture_trace"],
            "sampling_rate": [1, 2, 2, 2],
            "duration_cohort": ["short_le_15s", "short_le_15s", "short_le_15s", "long_gt_15s"],
            "metric_name": [
                "flow_byte_size_underestimation_factor",
                "flow_byte_size_underestimation_factor",
                "flow_byte_size_overestimation_factor",
                "flow_duration_underestimation_factor",
            ],
            "mean": [1.0, 0.5, 2.25, 0.4],
            "stddev": [0.0, None, 1.0606601718, None],
            "defined_count": [2, 1, 2, 1],
        }
    ).write_parquet(table_dir / "fixture_trace_metric_summary.parquet")
    pl.DataFrame(
        {
            "dataset_id": ["fixture_trace", "fixture_trace", "fixture_trace", "fixture_trace"],
            "sampling_rate": [2, 2, 2, 2],
            "duration_cohort": ["short_le_15s", "short_le_15s", "short_le_15s", "long_gt_15s"],
            "sampled_flow_id": ["s1", "s2", "s3", "s4"],
            "complete_flow_id": ["c1", "c2", "c3", "c4"],
            "sampled_fragment_ordinal": [1, 1, 1, 1],
            "protocol": ["tcp", "tcp", "tcp", "tcp"],
            "observed_sampled_byte_count": [25, 75, 300, 40],
            "sampled_byte_size": [50, 150, 600, 80],
            "sampled_duration_seconds": [4.0, 5.0, 6.0, 8.0],
            "sampled_byte_sending_rate": [12.5, 30.0, 100.0, 10.0],
            "complete_byte_size": [100, 100, 200, 300],
            "complete_duration_seconds": [5.0, 5.0, 7.0, 20.0],
            "complete_byte_sending_rate": [20.0, 20.0, 28.5714285714, 15.0],
            "flow_duration_underestimation_factor": [0.8, 1.0, 0.8571428571, 0.4],
            "flow_byte_size_factor": [0.5, 1.5, 3.0, 0.2666666667],
            "flow_byte_size_underestimation_factor": [0.5, None, None, 0.2666666667],
            "flow_byte_size_overestimation_factor": [None, 1.5, 3.0, None],
            "post_flow_byte_sending_rate_factor": [0.625, 1.5, 3.5, 0.6666666667],
            "post_flow_byte_sending_rate_underestimation_factor": [0.625, None, None, 0.6666666667],
            "post_flow_byte_sending_rate_overestimation_factor": [None, 1.5, 3.5, None],
            "online_flow_byte_sending_rate_underestimation_factor": [0.9, None, None, None],
            "online_flow_byte_sending_rate_overestimation_factor": [None, 2.0, None, None],
        }
    ).write_parquet(table_dir / "fixture_trace_sampled_fragment_metrics.parquet")
    pl.DataFrame(
        {
            "dataset_id": ["fixture_trace"],
            "metric_name": ["flow_byte_size"],
            "mean": [150.0],
            "stddev": [70.710678],
            "median": [150.0],
            "p95": [195.0],
            "defined_count": [2],
        }
    ).write_parquet(table_dir / "fixture_trace_ground_truth_overview.parquet")

    parquet_path, markdown_path = module.build_metric_context_summary(
        dataset_id="fixture_trace",
        results_root=tmp_path / "results",
    )

    assert parquet_path == table_dir / "fixture_trace_metric_context_summary.parquet"
    assert markdown_path == table_dir / "fixture_trace_metric_context_summary.md"
    context = pl.read_parquet(parquet_path)

    over_row = context.filter(
        (pl.col("sampling_rate") == 2)
        & (pl.col("duration_cohort") == "short_le_15s")
        & (pl.col("metric_name") == "flow_byte_size_overestimation_factor")
    ).row(0, named=True)
    assert over_row["baseline_flow_count"] == 2
    assert over_row["detected_complete_flow_count"] == 1
    assert over_row["sampled_fragment_count"] == 3
    assert over_row["metric_defined_count"] == 2
    assert over_row["defined_share_of_baseline"] == pytest.approx(1.0)
    assert over_row["defined_share_of_detected"] == pytest.approx(2.0)
    assert over_row["defined_share_of_sampled_fragments"] == pytest.approx(2 / 3)
    assert over_row["factor_median"] == pytest.approx(2.25)
    assert over_row["factor_p95"] == pytest.approx(2.925)
    assert over_row["factor_max"] == pytest.approx(3.0)
    assert over_row["contributing_complete_byte_median"] == pytest.approx(150.0)
    assert over_row["contributing_complete_byte_p95"] == pytest.approx(195.0)

    rate_one_row = context.filter(
        (pl.col("sampling_rate") == 1)
        & (pl.col("metric_name") == "flow_byte_size_underestimation_factor")
    ).row(0, named=True)
    assert rate_one_row["factor_median"] == pytest.approx(1.0)
    assert rate_one_row["factor_p99"] == pytest.approx(1.0)

    markdown = markdown_path.read_text(encoding="utf-8")
    assert "Short and long cohorts are duration based" in markdown
    assert "flow_byte_size_overestimation_factor" in markdown


def test_metric_context_summary_fails_when_inputs_are_missing(tmp_path: Path) -> None:
    module = _load_script_module()

    with pytest.raises(FileNotFoundError, match="Missing coverage summary"):
        module.build_metric_context_summary(
            dataset_id="fixture_trace",
            results_root=tmp_path / "results",
        )
