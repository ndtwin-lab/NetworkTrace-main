"""Helpers for bounded parquet output assembly."""

from __future__ import annotations

from pathlib import Path
from typing import Callable, Iterable

import polars as pl


def stream_copy_parquet_parts(
    *,
    input_paths: tuple[Path, ...],
    output_path: Path,
    empty_frame_factory: Callable[[], pl.DataFrame] | None = None,
) -> None:
    """Copy one or more parquet files into a single output without full materialisation."""

    if not input_paths:
        if empty_frame_factory is None:
            raise ValueError("stream_copy_parquet_parts requires input paths or an empty-frame factory.")
        _remove_existing_output_file(output_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        empty_frame_factory().write_parquet(output_path)
        return

    pq = _load_pyarrow_parquet()
    if pq is None:
        _remove_existing_output_file(output_path)
        (
            pl.concat([pl.scan_parquet(path) for path in input_paths], how="vertical")
            .sink_parquet(output_path)
        )
        return

    _remove_existing_output_file(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    parquet_writer = None
    wrote_rows = False
    try:
        for input_path in input_paths:
            parquet_file = pq.ParquetFile(input_path)
            row_group_count = int(parquet_file.metadata.num_row_groups)
            for row_group_index in range(row_group_count):
                table = parquet_file.read_row_group(row_group_index)
                if parquet_writer is None:
                    parquet_writer = pq.ParquetWriter(output_path, table.schema)
                parquet_writer.write_table(table)
                wrote_rows = True

        if not wrote_rows:
            if empty_frame_factory is None:
                raise ValueError("Parquet inputs were empty and no empty-frame factory was provided.")
            empty_frame_factory().write_parquet(output_path)
    finally:
        if parquet_writer is not None:
            parquet_writer.close()


def stream_write_parquet_frames(
    *,
    output_path: Path,
    frames: Iterable[pl.DataFrame],
    empty_frame_factory: Callable[[], pl.DataFrame],
) -> None:
    """Write an iterable of already-transformed data frames into one parquet file."""

    pq = _load_pyarrow_parquet()
    if pq is None:
        materialized_frames = [frame for frame in frames if not frame.is_empty()]
        _remove_existing_output_file(output_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        if not materialized_frames:
            empty_frame_factory().write_parquet(output_path)
            return
        pl.concat(materialized_frames, how="vertical").write_parquet(output_path)
        return

    _remove_existing_output_file(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    parquet_writer = None
    wrote_rows = False
    try:
        for frame in frames:
            if frame.is_empty():
                continue
            table = frame.to_arrow()
            if parquet_writer is None:
                parquet_writer = pq.ParquetWriter(output_path, table.schema)
            parquet_writer.write_table(table)
            wrote_rows = True

        if not wrote_rows:
            empty_frame_factory().write_parquet(output_path)
    finally:
        if parquet_writer is not None:
            parquet_writer.close()


def _remove_existing_output_file(path: Path) -> None:
    if path.exists():
        path.unlink()


def _load_pyarrow_parquet():
    try:
        import pyarrow.parquet as pq
    except ImportError:  # pragma: no cover - fallback remains available only when pyarrow is absent
        return None
    return pq
