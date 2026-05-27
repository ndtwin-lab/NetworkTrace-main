"""Ingest and decompression module implementation."""

from concurrent.futures import ThreadPoolExecutor
from functools import partial
import gzip
from hashlib import sha256
import lzma
from pathlib import Path
import shutil
import zipfile

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .constants import PREFERRED_TABULAR_FORMAT
from .dataset_registry import detect_capture_format, detect_capture_format_from_header_bytes
from .logging import progress_bar
from .types import (
    ArtifactContract,
    ArtifactKind,
    CaptureFormat,
    CompressionType,
    ModuleName,
)

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.INGEST,
    description="Discover raw captures, preserve them immutably, and stage readable packet captures.",
    inputs=(
        "dataset registry manifest",
        "raw capture files",
        "supported compression settings",
    ),
    outputs=(
        ArtifactContract(
            name="staged_captures",
            relative_path_template="cache/staged/{dataset_id}/",
            format="pcap/pcapng",
            description="Immutable staged capture files ready for parsing.",
            kind=ArtifactKind.DIRECTORY,
        ),
        ArtifactContract(
            name="ingest_manifest",
            relative_path_template="results/{dataset_id}/meta/ingest_manifest.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Structured metadata describing staged capture files.",
        ),
    ),
    implemented=True,
)


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def run_module(config: PipelineConfig) -> Path:
    """Stage immutable packet-capture files for parsing."""

    import polars as pl

    artifact_paths = build_artifact_paths(config)
    if not artifact_paths.dataset_registry.exists():
        raise FileNotFoundError(
            f"Dataset registry manifest is missing. Run {ModuleName.DATASET_REGISTRY} first: "
            f"{artifact_paths.dataset_registry}"
        )

    registry_frame = pl.read_parquet(artifact_paths.dataset_registry)
    if registry_frame.is_empty():
        raise ValueError("Dataset registry manifest is empty.")

    artifact_paths.staged_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.processed_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.results_meta_dir.mkdir(parents=True, exist_ok=True)

    manifest_rows: list[dict[str, object]] = []
    registry_rows = list(registry_frame.iter_rows(named=True))
    stage_row = partial(_stage_registry_row, staged_dir=artifact_paths.staged_dir)
    with progress_bar(
        total=registry_frame.height,
        desc=f"{config.dataset.dataset_id}: ingest",
        unit="file",
    ) as bar:
        if config.runtime.workers > 1 and len(registry_rows) > 1:
            with ThreadPoolExecutor(max_workers=min(config.runtime.workers, len(registry_rows))) as executor:
                for staged_rows in executor.map(stage_row, registry_rows):
                    manifest_rows.extend(staged_rows)
                    bar.update(1)
        else:
            for row in registry_rows:
                manifest_rows.extend(stage_row(row))
                bar.update(1)

    if not manifest_rows:
        raise ValueError("Ingest did not stage any capture files.")

    pl.DataFrame(manifest_rows).write_parquet(artifact_paths.ingest_manifest)
    return artifact_paths.ingest_manifest


def _stage_registry_row(row: dict[str, object], staged_dir: Path) -> list[dict[str, object]]:
    source_file = Path(str(row["raw_file"]))
    discovery_index = int(row["discovery_index"])
    compression_type = CompressionType(str(row["compression_type"]))

    if compression_type == CompressionType.NONE:
        capture_format = CaptureFormat(str(row["capture_format_hint"]))
        staged_file = staged_dir / _build_staged_filename(
            discovery_index=discovery_index,
            basename=source_file.name,
        )
        shutil.copy2(source_file, staged_file)
        return [
            _build_manifest_row(
                dataset_id=str(row["dataset_id"]),
                source_file=source_file,
                staged_file=staged_file,
                staging_action="copied",
                capture_format=capture_format,
                compression_type=compression_type,
                source_discovery_index=discovery_index,
                source_member_index=1,
                archive_member_path=None,
            )
        ]

    if compression_type == CompressionType.GZIP:
        staged_file = staged_dir / _build_staged_filename(
            discovery_index=discovery_index,
            basename=source_file.name.removesuffix(".gz"),
        )
        with gzip.open(source_file, "rb") as source_handle, staged_file.open("wb") as target_handle:
            shutil.copyfileobj(source_handle, target_handle)
        capture_format = _infer_staged_capture_format(staged_file)
        return [
            _build_manifest_row(
                dataset_id=str(row["dataset_id"]),
                source_file=source_file,
                staged_file=staged_file,
                staging_action="decompressed_gzip",
                capture_format=capture_format,
                compression_type=compression_type,
                source_discovery_index=discovery_index,
                source_member_index=1,
                archive_member_path=None,
            )
        ]

    if compression_type == CompressionType.XZ:
        staged_file = staged_dir / _build_staged_filename(
            discovery_index=discovery_index,
            basename=source_file.name.removesuffix(".xz"),
        )
        with lzma.open(source_file, "rb") as source_handle, staged_file.open("wb") as target_handle:
            shutil.copyfileobj(source_handle, target_handle)
        capture_format = _infer_staged_capture_format(staged_file)
        return [
            _build_manifest_row(
                dataset_id=str(row["dataset_id"]),
                source_file=source_file,
                staged_file=staged_file,
                staging_action="decompressed_xz",
                capture_format=capture_format,
                compression_type=compression_type,
                source_discovery_index=discovery_index,
                source_member_index=1,
                archive_member_path=None,
            )
        ]

    if compression_type == CompressionType.ZIP:
        manifest_rows: list[dict[str, object]] = []
        with zipfile.ZipFile(source_file) as archive:
            capture_members = [
                (member, _infer_zip_member_capture_format(archive, member))
                for member in archive.infolist()
                if not member.is_dir()
            ]
            capture_members = [
                (member, capture_format)
                for member, capture_format in capture_members
                if capture_format is not None
            ]
            if not capture_members:
                raise ValueError(
                    f"No readable PCAP or PCAPNG member found in ZIP archive: {source_file}"
                )

            for member_index, (member, capture_format) in enumerate(capture_members, start=1):
                staged_file = staged_dir / _build_staged_filename(
                    discovery_index=discovery_index,
                    basename=_sanitize_member_filename(member.filename),
                    member_index=member_index,
                )
                with archive.open(member, "r") as source_handle, staged_file.open("wb") as target_handle:
                    shutil.copyfileobj(source_handle, target_handle)
                manifest_rows.append(
                    _build_manifest_row(
                        dataset_id=str(row["dataset_id"]),
                        source_file=source_file,
                        staged_file=staged_file,
                        staging_action=f"extracted_zip:{member.filename}",
                        capture_format=capture_format,
                        compression_type=compression_type,
                        source_discovery_index=discovery_index,
                        source_member_index=member_index,
                        archive_member_path=member.filename,
                    )
                )
        return manifest_rows

    if compression_type == CompressionType.RAR:
        raise ValueError(
            f"RAR archives are not supported by the local MVP ingest module without extra tooling: {source_file}"
        )

    raise ValueError(f"Unsupported compression type during ingest: {source_file}")


def _build_manifest_row(
    *,
    dataset_id: str,
    source_file: Path,
    staged_file: Path,
    staging_action: str,
    capture_format: CaptureFormat,
    compression_type: CompressionType,
    source_discovery_index: int,
    source_member_index: int,
    archive_member_path: str | None,
) -> dict[str, object]:
    return {
        "dataset_id": dataset_id,
        "source_discovery_index": source_discovery_index,
        "source_member_index": source_member_index,
        "source_file": str(source_file),
        "archive_member_path": archive_member_path,
        "staged_file": str(staged_file),
        "staging_action": staging_action,
        "capture_format": capture_format.value,
        "compression_type": compression_type.value,
        "source_sha256": _sha256_file(source_file),
        "staged_sha256": _sha256_file(staged_file),
        "source_size_bytes": source_file.stat().st_size,
        "staged_size_bytes": staged_file.stat().st_size,
    }


def _build_staged_filename(
    *,
    discovery_index: int,
    basename: str,
    member_index: int | None = None,
) -> str:
    safe_basename = _sanitize_member_filename(basename)
    if member_index is None:
        return f"{discovery_index:04d}__{safe_basename}"
    return f"{discovery_index:04d}__{member_index:04d}__{safe_basename}"


def _sanitize_member_filename(value: str) -> str:
    parts = [part for part in Path(value).parts if part not in {"", ".", ".."}]
    safe_name = "__".join(parts) if parts else Path(value).name
    return safe_name.replace(":", "_")


def _infer_staged_capture_format(path: Path) -> CaptureFormat:
    return detect_capture_format(path)


def _infer_zip_member_capture_format(archive: zipfile.ZipFile, member: zipfile.ZipInfo) -> CaptureFormat | None:
    with archive.open(member, "r") as member_handle:
        header = member_handle.read(4)

    try:
        return detect_capture_format_from_header_bytes(header)
    except ValueError:
        return None


def _sha256_file(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
