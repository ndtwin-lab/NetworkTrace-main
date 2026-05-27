"""Helpers for resolving dataset-specific artifact paths."""

from dataclasses import dataclass
from pathlib import Path

from .config import PipelineConfig


@dataclass(frozen=True)
class DatasetArtifactPaths:
    """Absolute artifact paths for a configured dataset."""

    dataset_id: str
    staged_dir: Path
    processed_dir: Path
    results_meta_dir: Path
    results_tables_dir: Path
    results_plots_dir: Path
    results_logs_dir: Path
    tmp_dir: Path
    dataset_registry: Path
    ingest_manifest: Path
    packets: Path
    packet_seconds: Path
    packet_extraction_manifest: Path
    baseline_flows: Path
    sampling_plan: Path
    sampled_packets_dir: Path
    sampled_flows_dir: Path
    sampling_manifest: Path
    flow_fragment_mapping: Path
    ground_truth_overview: Path
    complete_flow_coverage: Path
    coverage_summary: Path
    sampled_fragment_metrics: Path
    metric_summary: Path
    flow_analysis_values_txt: Path
    plot_query_dir: Path
    plots_dir: Path
    resolved_dataset: Path
    run_manifest: Path
    stage_ledger: Path
    runtime_log: Path


def build_artifact_paths(config: PipelineConfig) -> DatasetArtifactPaths:
    """Build absolute artifact paths from the configured output roots."""

    dataset_id = config.dataset.dataset_id
    staged_dir = config.output.staged_dir / dataset_id
    processed_dir = config.output.processed_dir / dataset_id

    return DatasetArtifactPaths(
        dataset_id=dataset_id,
        staged_dir=staged_dir,
        processed_dir=processed_dir,
        results_meta_dir=config.output.results_meta_dir,
        results_tables_dir=config.output.results_tables_dir,
        results_plots_dir=config.output.results_plots_dir,
        results_logs_dir=config.output.results_logs_dir,
        tmp_dir=processed_dir / "tmp",
        dataset_registry=config.output.results_meta_dir / "dataset_registry.parquet",
        ingest_manifest=config.output.results_meta_dir / "ingest_manifest.parquet",
        packets=processed_dir / "packets.parquet",
        packet_seconds=config.output.results_tables_dir / f"{dataset_id}_packet_seconds.parquet",
        packet_extraction_manifest=config.output.results_meta_dir / "packet_extraction_manifest.parquet",
        baseline_flows=processed_dir / "baseline_flows.parquet",
        sampling_plan=config.output.results_tables_dir / f"{dataset_id}_sampling_plan.parquet",
        sampled_packets_dir=processed_dir / "sampled_packets",
        sampled_flows_dir=processed_dir / "sampled_flows",
        sampling_manifest=config.output.results_meta_dir / "sampling_runs.parquet",
        flow_fragment_mapping=config.output.results_tables_dir / f"{dataset_id}_flow_fragment_mapping.parquet",
        ground_truth_overview=config.output.results_tables_dir / f"{dataset_id}_ground_truth_overview.parquet",
        complete_flow_coverage=config.output.results_tables_dir / f"{dataset_id}_complete_flow_coverage.parquet",
        coverage_summary=config.output.results_tables_dir / f"{dataset_id}_coverage_summary.parquet",
        sampled_fragment_metrics=config.output.results_tables_dir / f"{dataset_id}_sampled_fragment_metrics.parquet",
        metric_summary=config.output.results_tables_dir / f"{dataset_id}_metric_summary.parquet",
        flow_analysis_values_txt=config.output.results_tables_dir / f"{dataset_id}_flow_analysis_values.txt",
        plot_query_dir=config.output.results_tables_dir / "plot_query",
        plots_dir=config.output.results_plots_dir,
        resolved_dataset=config.output.results_meta_dir / "resolved_dataset.yaml",
        run_manifest=config.output.results_meta_dir / "run_manifest.yaml",
        stage_ledger=config.output.results_meta_dir / "stage_ledger.yaml",
        runtime_log=config.output.results_logs_dir / "run.log",
    )
