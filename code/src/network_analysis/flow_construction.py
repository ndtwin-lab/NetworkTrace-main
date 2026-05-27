"""Ground-truth flow construction module implementation."""

from contextlib import nullcontext
from datetime import datetime
import heapq
from pathlib import Path
from time import perf_counter
from typing import Any, Iterator

import polars as pl

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .constants import PREFERRED_TABULAR_FORMAT
from .logging import emit_runtime_event, format_elapsed, progress_bar
from .types import ArtifactContract, ByteBasis, ModuleName

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.FLOW_CONSTRUCTION,
    description="Reconstruct unsampled directional baseline flows from canonical packets.",
    inputs=(
        "canonical packet table",
        "flow-key definition",
        "inactivity timeout",
        "size basis",
    ),
    outputs=(
        ArtifactContract(
            name="baseline_flows",
            relative_path_template="cache/processed/{dataset_id}/baseline_flows.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Ground-truth 1:1 baseline flow records.",
        ),
    ),
    implemented=True,
)

BASE_FLOW_PARTITION_COUNT = 128
LOW_MEMORY_FLOW_PARTITION_COUNT = 256
BASE_FLOW_PARTITION_BUFFER_ROW_LIMIT = 2_048
LOW_MEMORY_FLOW_PARTITION_BUFFER_ROW_LIMIT = 1_024
FLOW_PACKET_BATCH_SIZE = 20_000
FLOW_RUN_BATCH_SIZE = 4_096

FLOW_PACKET_SCHEMA = {
    "dataset_id": pl.Utf8,
    "packet_index": pl.Int64,
    "timestamp_us": pl.Int64,
    "timestamp": pl.Datetime(time_unit="us", time_zone="UTC"),
    "captured_len": pl.Int64,
    "wire_len": pl.Int64,
    "src_ip": pl.Utf8,
    "dst_ip": pl.Utf8,
    "src_port": pl.Int32,
    "dst_port": pl.Int32,
    "protocol": pl.Utf8,
}

BASELINE_FLOW_OUTPUT_COLUMNS = (
    "dataset_id",
    "flow_id",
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
    "packet_count",
    "byte_count",
    "sending_rate_packets_per_second",
    "sending_rate_bytes_per_second",
    "size_basis",
    "byte_basis",
)

BASELINE_FLOW_OUTPUT_SCHEMA = {
    "dataset_id": pl.Utf8,
    "flow_id": pl.Utf8,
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
    "packet_count": pl.Int64,
    "byte_count": pl.Int64,
    "sending_rate_packets_per_second": pl.Float64,
    "sending_rate_bytes_per_second": pl.Float64,
    "size_basis": pl.Utf8,
    "byte_basis": pl.Utf8,
}

BASELINE_FLOW_OUTPUT_BATCH_SIZE = 4_096

FLOW_ROW_SCHEMA = {
    "dataset_id": pl.Utf8,
    "src_ip": pl.Utf8,
    "dst_ip": pl.Utf8,
    "src_port": pl.Int64,
    "dst_port": pl.Int64,
    "protocol": pl.Utf8,
    "flow_sequence": pl.Int64,
    "start_timestamp_us": pl.Int64,
    "end_timestamp_us": pl.Int64,
    "start_ts": pl.Datetime(time_unit="us", time_zone="UTC"),
    "end_ts": pl.Datetime(time_unit="us", time_zone="UTC"),
    "start_packet_index": pl.Int64,
    "end_packet_index": pl.Int64,
    "duration_seconds": pl.Float64,
    "packet_count": pl.Int64,
    "byte_count": pl.Int64,
    "sending_rate_packets_per_second": pl.Float64,
    "sending_rate_bytes_per_second": pl.Float64,
    "size_basis": pl.Utf8,
    "byte_basis": pl.Utf8,
}


class _NoOpProgressBar:
    """Minimal progress sink used when a nested bar is intentionally disabled."""

    def update(self, _: int = 1) -> None:
        return None


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def run_module(config: PipelineConfig) -> Path:
    """Reconstruct baseline flows from the canonical packet table."""

    artifact_paths = build_artifact_paths(config)
    if not artifact_paths.packets.exists():
        raise FileNotFoundError(
            f"Canonical packet table is missing. Run {ModuleName.PACKET_EXTRACTION} first: {artifact_paths.packets}"
        )

    artifact_paths.processed_dir.mkdir(parents=True, exist_ok=True)
    partition_root = artifact_paths.tmp_dir / "baseline_partitions"
    flow_parts_dir = artifact_paths.tmp_dir / "baseline_flow_parts"
    partition_started_at = perf_counter()
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] flow construction partitioning eligible packets starting"
    )
    partition_paths = _partition_eligible_packets(
        packet_paths=(artifact_paths.packets,),
        config=config,
        partition_root=partition_root,
        progress_desc=f"{config.dataset.dataset_id}: baseline partitioning",
    )
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] flow construction partitioning completed in "
        f"{format_elapsed(perf_counter() - partition_started_at)} with {len(partition_paths)} active partitions"
    )
    reconstruction_started_at = perf_counter()
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] flow construction reconstructing partitioned flows starting"
    )
    flow_part_paths = _build_flow_parts_from_partitions(
        partition_paths=partition_paths,
        config=config,
        flow_parts_dir=flow_parts_dir,
        progress_desc=f"{config.dataset.dataset_id}: baseline flow reconstruction",
    )
    if not flow_part_paths:
        raise ValueError("Flow construction found no flow-eligible packets in the packet table.")
    emit_runtime_event(
        f"[dataset {config.dataset.dataset_id}] flow construction reconstructed flows in "
        f"{format_elapsed(perf_counter() - reconstruction_started_at)} with {len(flow_part_paths)} flow run files"
    )

    _assemble_baseline_flows(
        flow_part_paths=flow_part_paths,
        config=config,
        output_path=artifact_paths.baseline_flows,
    )
    _cleanup_temp_dir(partition_root)
    _cleanup_temp_dir(flow_parts_dir)
    return artifact_paths.baseline_flows


def _partition_eligible_packets(
    *,
    packet_paths: tuple[Path, ...],
    config: PipelineConfig,
    partition_root: Path,
    progress_desc: str | None = None,
) -> dict[int, tuple[Path, ...]]:
    partition_count = _resolved_flow_partition_count(config)
    required_fields = (
        "dataset_id",
        "packet_index",
        "timestamp_us",
        "timestamp",
        "captured_len",
        "wire_len",
        *config.methodology.flow_key_fields,
    )
    partition_root.mkdir(parents=True, exist_ok=True)
    partition_buffers = {
        partition_id: _empty_partition_columns(config)
        for partition_id in range(partition_count)
    }
    partition_buffer_rows = {partition_id: 0 for partition_id in range(partition_count)}
    partition_paths: dict[int, list[Path]] = {partition_id: [] for partition_id in range(partition_count)}
    partition_part_indexes = {partition_id: 1 for partition_id in range(partition_count)}
    partition_buffer_row_limit = _resolved_flow_partition_buffer_row_limit(config)

    batch_iterator = (
        pl.scan_parquet([str(path) for path in packet_paths])
        .select("flow_eligible", *required_fields)
        .collect_batches(chunk_size=FLOW_PACKET_BATCH_SIZE)
    )
    progress_context = (
        progress_bar(
            total=max(_parquet_row_count(packet_paths), 1),
            desc=progress_desc,
            unit="packet",
            leave=False,
        )
        if progress_desc is not None
        else nullcontext(_NoOpProgressBar())
    )
    with progress_context as bar:
        for batch in batch_iterator:
            bar.update(batch.height)
            eligible_batch = batch.filter(pl.col("flow_eligible")).select(*required_fields)
            if eligible_batch.is_empty():
                continue
            byte_field = _resolve_byte_field(config.methodology.byte_basis)
            if eligible_batch.filter(pl.col(byte_field).is_null()).height > 0:
                raise ValueError(
                    "Flow-eligible packets contain null values for configured byte basis "
                    f"{config.methodology.byte_basis}."
                )

            batch_with_partitions = eligible_batch.with_columns(
                _partition_id_expr(
                    flow_key_fields=config.methodology.flow_key_fields,
                    partition_count=partition_count,
                )
            )
            for partition_frame in batch_with_partitions.partition_by("__partition_id", maintain_order=False):
                partition_id = int(partition_frame.item(0, "__partition_id"))
                _append_partition_frame(
                    columns=partition_buffers[partition_id],
                    frame=partition_frame.drop("__partition_id"),
                )
                partition_buffer_rows[partition_id] += partition_frame.height
                if partition_buffer_rows[partition_id] >= partition_buffer_row_limit:
                    _flush_partition_buffer(
                        partition_id=partition_id,
                        partition_buffers=partition_buffers,
                        partition_buffer_rows=partition_buffer_rows,
                        partition_paths=partition_paths,
                        partition_part_indexes=partition_part_indexes,
                        partition_root=partition_root,
                        config=config,
                    )

    _flush_partition_buffers(
        partition_buffers=partition_buffers,
        partition_buffer_rows=partition_buffer_rows,
        partition_paths=partition_paths,
        partition_part_indexes=partition_part_indexes,
        partition_root=partition_root,
        config=config,
    )
    return {
        partition_id: tuple(paths)
        for partition_id, paths in partition_paths.items()
        if paths
    }


def _resolved_flow_partition_count(config: PipelineConfig) -> int:
    memory_budget_mb = config.runtime.memory_budget_mb
    if memory_budget_mb is not None and memory_budget_mb <= 20_480:
        return LOW_MEMORY_FLOW_PARTITION_COUNT
    return BASE_FLOW_PARTITION_COUNT


def _resolved_flow_partition_buffer_row_limit(config: PipelineConfig) -> int:
    memory_budget_mb = config.runtime.memory_budget_mb
    if memory_budget_mb is not None and memory_budget_mb <= 20_480:
        return LOW_MEMORY_FLOW_PARTITION_BUFFER_ROW_LIMIT
    return BASE_FLOW_PARTITION_BUFFER_ROW_LIMIT


def _build_flow_parts_from_partitions(
    *,
    partition_paths: dict[int, tuple[Path, ...]],
    config: PipelineConfig,
    flow_parts_dir: Path,
    progress_desc: str | None = None,
) -> tuple[Path, ...]:
    flow_parts_dir.mkdir(parents=True, exist_ok=True)
    flow_part_paths: list[Path] = []

    progress_context = (
        progress_bar(
            total=max(len(partition_paths), 1),
            desc=progress_desc,
            unit="partition",
            leave=False,
        )
        if progress_desc is not None
        else nullcontext(_NoOpProgressBar())
    )
    with progress_context as bar:
        for partition_id in sorted(partition_paths):
            flow_run_rows: list[dict[str, object]] = []
            flow_run_index = 1
            packet_rows = _iter_sorted_partition_packet_rows(
                partition_part_paths=partition_paths[partition_id],
                config=config,
            )

            for flow_row in _iter_reconstructed_baseline_flows(packet_rows, config):
                flow_run_rows.append(flow_row)
                if len(flow_run_rows) >= FLOW_RUN_BATCH_SIZE:
                    flow_part_paths.append(
                        _flush_flow_run_batch(
                            rows=flow_run_rows,
                            flow_parts_dir=flow_parts_dir,
                            partition_id=partition_id,
                            flow_run_index=flow_run_index,
                            config=config,
                        )
                    )
                    flow_run_rows = []
                    flow_run_index += 1

            if flow_run_rows:
                flow_part_paths.append(
                    _flush_flow_run_batch(
                        rows=flow_run_rows,
                        flow_parts_dir=flow_parts_dir,
                        partition_id=partition_id,
                        flow_run_index=flow_run_index,
                        config=config,
                    )
                )
            bar.update(1)

    return tuple(flow_part_paths)


def _assemble_baseline_flows(
    *,
    flow_part_paths: tuple[Path, ...],
    config: PipelineConfig,
    output_path: Path,
) -> None:
    _remove_existing_output_path(output_path)
    pq = _load_pyarrow_parquet()
    use_pyarrow_writer = pq is not None
    if use_pyarrow_writer:
        output_path.parent.mkdir(parents=True, exist_ok=True)
    else:
        output_path.mkdir(parents=True, exist_ok=True)

    heap: list[tuple[tuple[object, ...], int, dict[str, object], Iterator[dict[str, object]]]] = []
    for stream_index, flow_part_path in enumerate(flow_part_paths):
        row_iterator = _iter_sorted_flow_rows(flow_part_path)
        first_row = next(row_iterator, None)
        if first_row is None:
            continue
        heapq.heappush(
            heap,
            (_flow_sort_key(first_row, config), stream_index, first_row, row_iterator),
        )

    if not heap:
        raise ValueError("Flow construction produced no finalized baseline flows to assemble.")

    batch_rows: list[dict[str, object]] = []
    flow_ordinal = 0
    output_part_index = 1
    parquet_writer: Any | None = None

    try:
        while heap:
            _, stream_index, row, row_iterator = heapq.heappop(heap)
            flow_ordinal += 1
            batch_rows.append(_baseline_output_row(row, config.dataset.dataset_id, flow_ordinal))
            if len(batch_rows) >= BASELINE_FLOW_OUTPUT_BATCH_SIZE:
                parquet_writer, output_part_index = _flush_baseline_output_batch(
                    rows=batch_rows,
                    output_path=output_path,
                    output_part_index=output_part_index,
                    parquet_writer=parquet_writer,
                    parquet_module=pq,
                )
                batch_rows = []

            next_row = next(row_iterator, None)
            if next_row is not None:
                heapq.heappush(
                    heap,
                    (_flow_sort_key(next_row, config), stream_index, next_row, row_iterator),
                )

        if batch_rows:
            parquet_writer, output_part_index = _flush_baseline_output_batch(
                rows=batch_rows,
                output_path=output_path,
                output_part_index=output_part_index,
                parquet_writer=parquet_writer,
                parquet_module=pq,
            )
    finally:
        if parquet_writer is not None:
            parquet_writer.close()


def _empty_partition_columns(config: PipelineConfig) -> dict[str, list[object]]:
    columns = {
        "dataset_id": [],
        "packet_index": [],
        "timestamp_us": [],
        "timestamp": [],
        "captured_len": [],
        "wire_len": [],
    }
    for field in config.methodology.flow_key_fields:
        columns[field] = []
    return columns


def _append_partition_frame(*, columns: dict[str, list[object]], frame) -> None:
    for column_name in columns:
        columns[column_name].extend(frame.get_column(column_name).to_list())


def _flush_partition_buffers(
    *,
    partition_buffers: dict[int, dict[str, list[object]]],
    partition_buffer_rows: dict[int, int],
    partition_paths: dict[int, list[Path]],
    partition_part_indexes: dict[int, int],
    partition_root: Path,
    config: PipelineConfig,
) -> None:
    for partition_id in partition_buffers:
        _flush_partition_buffer(
            partition_id=partition_id,
            partition_buffers=partition_buffers,
            partition_buffer_rows=partition_buffer_rows,
            partition_paths=partition_paths,
            partition_part_indexes=partition_part_indexes,
            partition_root=partition_root,
            config=config,
        )


def _flush_partition_buffer(
    *,
    partition_id: int,
    partition_buffers: dict[int, dict[str, list[object]]],
    partition_buffer_rows: dict[int, int],
    partition_paths: dict[int, list[Path]],
    partition_part_indexes: dict[int, int],
    partition_root: Path,
    config: PipelineConfig,
) -> None:
    columns = partition_buffers[partition_id]
    if not columns["packet_index"]:
        return

    part_path = partition_root / (
        f"partition_{partition_id:03d}_part_{partition_part_indexes[partition_id]:06d}.parquet"
    )
    (
        pl.DataFrame(columns, schema=_partition_schema(config))
        .sort(_packet_sort_columns(config))
        .write_parquet(part_path)
    )
    partition_paths[partition_id].append(part_path)
    partition_part_indexes[partition_id] += 1
    partition_buffers[partition_id] = _empty_partition_columns(config)
    partition_buffer_rows[partition_id] = 0


def _partition_schema(config: PipelineConfig) -> dict[str, pl.DataType]:
    schema = {
        "dataset_id": FLOW_PACKET_SCHEMA["dataset_id"],
        "packet_index": FLOW_PACKET_SCHEMA["packet_index"],
        "timestamp_us": FLOW_PACKET_SCHEMA["timestamp_us"],
        "timestamp": FLOW_PACKET_SCHEMA["timestamp"],
        "captured_len": FLOW_PACKET_SCHEMA["captured_len"],
        "wire_len": FLOW_PACKET_SCHEMA["wire_len"],
    }
    for field in config.methodology.flow_key_fields:
        schema[field] = FLOW_PACKET_SCHEMA[field]
    return schema


def _build_flow_part_frame(flow_rows: list[dict[str, object]]) -> pl.DataFrame:
    return pl.DataFrame(flow_rows, schema=FLOW_ROW_SCHEMA).with_columns(
        pl.col("src_port").cast(pl.Int32),
        pl.col("dst_port").cast(pl.Int32),
        pl.col("flow_sequence").cast(pl.Int64),
        pl.col("start_timestamp_us").cast(pl.Int64),
        pl.col("end_timestamp_us").cast(pl.Int64),
        pl.col("start_packet_index").cast(pl.Int64),
        pl.col("end_packet_index").cast(pl.Int64),
        pl.col("packet_count").cast(pl.Int64),
        pl.col("byte_count").cast(pl.Int64),
        pl.col("duration_seconds").cast(pl.Float64),
        pl.col("sending_rate_packets_per_second").cast(pl.Float64),
        pl.col("sending_rate_bytes_per_second").cast(pl.Float64),
    )


def _flush_flow_run_batch(
    *,
    rows: list[dict[str, object]],
    flow_parts_dir: Path,
    partition_id: int,
    flow_run_index: int,
    config: PipelineConfig,
) -> Path:
    flow_part_path = flow_parts_dir / (
        f"baseline_partition_{partition_id:03d}_run_{flow_run_index:06d}.parquet"
    )
    _build_flow_part_frame(rows).sort(_flow_sort_columns(config)).write_parquet(flow_part_path)
    return flow_part_path


def _packet_sort_columns(config: PipelineConfig) -> list[str]:
    return [*config.methodology.flow_key_fields, "timestamp_us", "packet_index"]


def _flow_sort_columns(config: PipelineConfig) -> list[str]:
    return ["start_ts", *config.methodology.flow_key_fields, "flow_sequence"]


def _packet_sort_key(row: dict[str, object], config: PipelineConfig) -> tuple[object, ...]:
    return (
        *(row[field] for field in config.methodology.flow_key_fields),
        int(row["timestamp_us"]),
        int(row["packet_index"]),
    )


def _flow_sort_key(row: dict[str, object], config: PipelineConfig) -> tuple[object, ...]:
    return (
        int(row["start_timestamp_us"]),
        *(row[field] for field in config.methodology.flow_key_fields),
        int(row["flow_sequence"]),
    )


def _iter_sorted_flow_rows(flow_part_path: Path) -> Iterator[dict[str, object]]:
    batch_iterator = pl.scan_parquet(flow_part_path).collect_batches(chunk_size=BASELINE_FLOW_OUTPUT_BATCH_SIZE)
    for batch in batch_iterator:
        for row in batch.iter_rows(named=True):
            yield row


def _iter_packet_rows(packet_part_path: Path) -> Iterator[dict[str, object]]:
    batch_iterator = pl.scan_parquet(packet_part_path).collect_batches(chunk_size=FLOW_PACKET_BATCH_SIZE)
    for batch in batch_iterator:
        for row in batch.iter_rows(named=True):
            yield row


def _iter_sorted_partition_packet_rows(
    *,
    partition_part_paths: tuple[Path, ...],
    config: PipelineConfig,
) -> Iterator[dict[str, object]]:
    heap: list[tuple[tuple[object, ...], int, dict[str, object], Iterator[dict[str, object]]]] = []
    for stream_index, partition_part_path in enumerate(partition_part_paths):
        row_iterator = _iter_packet_rows(partition_part_path)
        first_row = next(row_iterator, None)
        if first_row is None:
            continue
        heapq.heappush(
            heap,
            (_packet_sort_key(first_row, config), stream_index, first_row, row_iterator),
        )

    while heap:
        _, stream_index, row, row_iterator = heapq.heappop(heap)
        yield row
        next_row = next(row_iterator, None)
        if next_row is not None:
            heapq.heappush(
                heap,
                (_packet_sort_key(next_row, config), stream_index, next_row, row_iterator),
            )


def _baseline_output_row(
    row: dict[str, object],
    dataset_id: str,
    flow_ordinal: int,
) -> dict[str, object]:
    return {
        "dataset_id": dataset_id,
        "flow_id": f"{dataset_id}-flow-{flow_ordinal:06d}",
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
        "duration_seconds": row["duration_seconds"],
        "packet_count": row["packet_count"],
        "byte_count": row["byte_count"],
        "sending_rate_packets_per_second": row["sending_rate_packets_per_second"],
        "sending_rate_bytes_per_second": row["sending_rate_bytes_per_second"],
        "size_basis": row["size_basis"],
        "byte_basis": row["byte_basis"],
    }


def _baseline_output_frame(rows: list[dict[str, object]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=BASELINE_FLOW_OUTPUT_SCHEMA, orient="row").select(*BASELINE_FLOW_OUTPUT_COLUMNS)


def _flush_baseline_output_batch(
    *,
    rows: list[dict[str, object]],
    output_path: Path,
    output_part_index: int,
    parquet_writer: Any | None,
    parquet_module: Any | None,
) -> tuple[Any | None, int]:
    frame = _baseline_output_frame(rows)
    if parquet_module is not None:
        table = frame.to_arrow()
        if parquet_writer is None:
            parquet_writer = parquet_module.ParquetWriter(output_path, table.schema)
        parquet_writer.write_table(table)
        return parquet_writer, output_part_index

    part_path = output_path / f"part_{output_part_index:06d}.parquet"
    frame.write_parquet(part_path)
    return None, output_part_index + 1


def _remove_existing_output_path(path: Path) -> None:
    if not path.exists():
        return
    if path.is_file():
        path.unlink()
        return
    _cleanup_temp_dir(path)


def _parquet_row_count(paths: tuple[Path, ...]) -> int:
    pq = _load_pyarrow_parquet()
    total_rows = 0
    for path in paths:
        if pq is not None:
            try:
                total_rows += int(pq.ParquetFile(path).metadata.num_rows)
                continue
            except Exception:
                pass
        total_rows += int(
            pl.scan_parquet(path)
            .select(pl.len().alias("row_count"))
            .collect()
            .item(0, "row_count")
        )
    return total_rows


def _load_pyarrow_parquet():
    try:
        import pyarrow.parquet as pq
    except ImportError:  # pragma: no cover - fallback is exercised only when pyarrow is unavailable
        return None
    return pq


def _partition_id_expr(*, flow_key_fields: tuple[str, ...], partition_count: int):
    return (
        pl.struct(list(flow_key_fields))
        .hash(seed=0, seed_1=1, seed_2=2, seed_3=3)
        .mod(partition_count)
        .cast(pl.Int64)
        .alias("__partition_id")
    )


def _cleanup_temp_dir(path: Path) -> None:
    if not path.exists():
        return
    for member in sorted(path.rglob("*"), key=lambda candidate: len(candidate.parts), reverse=True):
        if member.is_file():
            member.unlink()
        elif member.is_dir():
            member.rmdir()
    path.rmdir()


def _prepare_eligible_packets(packet_frame, config: PipelineConfig):
    import polars as pl

    required_fields = (
        "dataset_id",
        "packet_index",
        "timestamp_us",
        "timestamp",
        "captured_len",
        "wire_len",
        *config.methodology.flow_key_fields,
    )
    missing_fields = [field for field in required_fields if field not in packet_frame.columns]
    if missing_fields:
        raise ValueError(f"Canonical packet table is missing required fields for flow construction: {missing_fields}")

    eligible_packets = (
        packet_frame.filter(pl.col("flow_eligible"))
        .select(
            "dataset_id",
            "packet_index",
            "timestamp_us",
            "timestamp",
            "captured_len",
            "wire_len",
            *config.methodology.flow_key_fields,
        )
        .sort([*config.methodology.flow_key_fields, "timestamp_us", "packet_index"])
    )
    if eligible_packets.is_empty():
        return eligible_packets

    null_key_fields = [
        field
        for field in config.methodology.flow_key_fields
        if eligible_packets.filter(pl.col(field).is_null()).height > 0
    ]
    if null_key_fields:
        raise ValueError(
            "Flow-eligible packets contain null values for configured flow-key fields: "
            f"{', '.join(null_key_fields)}"
        )

    byte_field = _resolve_byte_field(config.methodology.byte_basis)
    if eligible_packets.filter(pl.col(byte_field).is_null()).height > 0:
        raise ValueError(
            "Flow-eligible packets contain null values for configured byte basis "
            f"{config.methodology.byte_basis}."
        )

    return eligible_packets


def _iter_reconstructed_baseline_flows(
    packet_rows: Iterator[dict[str, object]],
    config: PipelineConfig,
) -> Iterator[dict[str, object]]:
    flow_key_fields = config.methodology.flow_key_fields
    timeout_seconds = float(config.methodology.inactivity_timeout_seconds)
    byte_field = _resolve_byte_field(config.methodology.byte_basis)

    current_state: dict[str, object] | None = None
    current_key: tuple[object, ...] | None = None
    flow_sequence = 0

    for row in packet_rows:
        key = tuple(row[field] for field in flow_key_fields)
        timestamp_us = int(row["timestamp_us"])
        timestamp = _normalize_timestamp(row["timestamp"])
        packet_index = int(row["packet_index"])
        packet_bytes = int(row[byte_field])

        if current_state is None or current_key != key:
            if current_state is not None:
                yield _finalize_flow_row(current_state, config)
            current_key = key
            flow_sequence = 1
            current_state = _start_flow_state(
                row,
                timestamp_us,
                timestamp,
                packet_index,
                packet_bytes,
                flow_sequence,
            )
            continue

        gap_seconds = (timestamp_us - current_state["end_timestamp_us"]) / 1_000_000
        if gap_seconds > timeout_seconds:
            yield _finalize_flow_row(current_state, config)
            flow_sequence += 1
            current_state = _start_flow_state(
                row,
                timestamp_us,
                timestamp,
                packet_index,
                packet_bytes,
                flow_sequence,
            )
            continue

        current_state["end_ts"] = timestamp
        current_state["end_timestamp_us"] = timestamp_us
        current_state["end_packet_index"] = packet_index
        current_state["packet_count"] += 1
        current_state["byte_count"] += packet_bytes

    if current_state is not None:
        yield _finalize_flow_row(current_state, config)


def _reconstruct_baseline_flows(packet_frame, config: PipelineConfig) -> list[dict[str, object]]:
    return list(
        _iter_reconstructed_baseline_flows(
            packet_frame.iter_rows(named=True),
            config,
        )
    )


def _start_flow_state(
    row: dict[str, object],
    timestamp_us: int,
    timestamp: datetime,
    packet_index: int,
    packet_bytes: int,
    flow_sequence: int,
) -> dict[str, object]:
    return {
        "dataset_id": str(row["dataset_id"]),
        "flow_key": {
            field: row[field]
            for field in row
            if field
            not in {"dataset_id", "packet_index", "timestamp_us", "timestamp", "captured_len", "wire_len"}
        },
        "flow_sequence": flow_sequence,
        "start_timestamp_us": timestamp_us,
        "start_ts": timestamp,
        "end_ts": timestamp,
        "end_timestamp_us": timestamp_us,
        "start_packet_index": packet_index,
        "end_packet_index": packet_index,
        "packet_count": 1,
        "byte_count": packet_bytes,
    }


def _finalize_flow_row(state: dict[str, object], config: PipelineConfig) -> dict[str, object]:
    start_ts = state["start_ts"]
    end_ts = state["end_ts"]
    duration_seconds = (end_ts - start_ts).total_seconds()
    packet_count = int(state["packet_count"])
    byte_count = int(state["byte_count"])

    row = {
        "dataset_id": state["dataset_id"],
        **state["flow_key"],
        "flow_sequence": int(state["flow_sequence"]),
        "start_timestamp_us": int(state["start_timestamp_us"]),
        "end_timestamp_us": int(state["end_timestamp_us"]),
        "start_ts": start_ts,
        "end_ts": end_ts,
        "start_packet_index": int(state["start_packet_index"]),
        "end_packet_index": int(state["end_packet_index"]),
        "duration_seconds": float(duration_seconds),
        "packet_count": packet_count,
        "byte_count": byte_count,
        "sending_rate_packets_per_second": None,
        "sending_rate_bytes_per_second": None,
        "size_basis": str(config.methodology.size_basis),
        "byte_basis": str(config.methodology.byte_basis),
    }

    if duration_seconds > 0:
        row["sending_rate_packets_per_second"] = packet_count / duration_seconds
        row["sending_rate_bytes_per_second"] = byte_count / duration_seconds

    return row


def _resolve_byte_field(byte_basis: ByteBasis) -> str:
    if byte_basis == ByteBasis.CAPTURED_LEN:
        return "captured_len"
    if byte_basis == ByteBasis.WIRE_LEN:
        return "wire_len"
    raise ValueError(f"Unsupported byte basis for flow construction: {byte_basis}")


def _normalize_timestamp(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise TypeError(f"Expected packet timestamps to be datetimes, got {type(value)!r}")
    return value
