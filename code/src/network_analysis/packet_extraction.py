"""Packet extraction module implementation."""

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import socket
from time import perf_counter
from typing import BinaryIO, Iterator

import polars as pl

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .constants import PREFERRED_TABULAR_FORMAT
from .logging import emit_runtime_event, format_elapsed, progress_bar
from .parquet_streaming import stream_copy_parquet_parts
from .types import ArtifactContract, CaptureFormat, ModuleName

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.PACKET_EXTRACTION,
    description="Extract canonical packet metadata tables and per-second packet counts from staged packet captures.",
    inputs=(
        "ingest manifest",
        "staged capture files",
        "packet parser configuration",
    ),
    outputs=(
        ArtifactContract(
            name="canonical_packet_table",
            relative_path_template="cache/processed/{dataset_id}/packets.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Canonical packet table used by downstream flow reconstruction.",
        ),
        ArtifactContract(
            name="packet_seconds",
            relative_path_template="results/{dataset_id}/tables/{dataset_id}_packet_seconds.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Per-second packet counts used by deterministic per-second sampling-plan generation.",
        ),
        ArtifactContract(
            name="packet_extraction_manifest",
            relative_path_template="results/{dataset_id}/meta/packet_extraction_manifest.parquet",
            format=PREFERRED_TABULAR_FORMAT,
            description="Extraction metadata including eligible and ineligible packet counts.",
        ),
    ),
    implemented=True,
)

PACKET_BATCH_SIZE = 20_000

PACKET_COLUMN_SCHEMA = {
    "packet_index": pl.Int64,
    "dataset_id": pl.Utf8,
    "source_discovery_index": pl.Int64,
    "source_member_index": pl.Int64,
    "source_file": pl.Utf8,
    "source_packet_index": pl.Int64,
    "timestamp_us": pl.Int64,
    "captured_len": pl.Int64,
    "wire_len": pl.Int64,
    "protocol": pl.Utf8,
    "src_ip": pl.Utf8,
    "dst_ip": pl.Utf8,
    "src_port": pl.Int32,
    "dst_port": pl.Int32,
    "tcp_flags": pl.Utf8,
    "flow_eligible": pl.Boolean,
    "flow_ineligible_reason": pl.Utf8,
}

PACKET_SECOND_SCHEMA = {
    "dataset_id": pl.Utf8,
    "second_start_timestamp_us": pl.Int64,
    "second_end_timestamp_us": pl.Int64,
    "packet_count": pl.Int64,
    "flow_eligible_packet_count": pl.Int64,
    "first_packet_index": pl.Int64,
    "last_packet_index": pl.Int64,
}


@dataclass(frozen=True)
class ParsedPacket:
    """Packet bytes plus capture-header length metadata."""

    timestamp_seconds: float
    packet_bytes: bytes
    captured_len: int
    wire_len: int


@dataclass
class PacketSecondStats:
    """Bounded per-second counters emitted by packet extraction."""

    packet_count: int = 0
    flow_eligible_packet_count: int = 0
    first_packet_index: int | None = None
    last_packet_index: int | None = None


@dataclass
class PacketExtractionState:
    """Bounded in-memory packet extraction state for one dataset."""

    part_paths: list[Path]
    packet_columns: dict[str, list[object]]
    next_packet_index: int = 1
    next_part_index: int = 1
    total_packets: int = 0
    flow_eligible_packets: int = 0
    earliest_timestamp_us: int | None = None
    latest_timestamp_us: int | None = None
    second_buckets: dict[int, PacketSecondStats] | None = None


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def run_module(config: PipelineConfig) -> tuple[Path, Path, Path]:
    """Extract a canonical packet table from staged capture files."""

    import polars as pl

    artifact_paths = build_artifact_paths(config)
    if not artifact_paths.ingest_manifest.exists():
        raise FileNotFoundError(
            f"Ingest manifest is missing. Run {ModuleName.INGEST} first: {artifact_paths.ingest_manifest}"
        )

    ingest_manifest = pl.read_parquet(artifact_paths.ingest_manifest).sort(
        ["source_discovery_index", "source_member_index"]
    )
    if ingest_manifest.is_empty():
        raise ValueError("Ingest manifest is empty.")

    artifact_paths.processed_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.results_meta_dir.mkdir(parents=True, exist_ok=True)
    artifact_paths.results_tables_dir.mkdir(parents=True, exist_ok=True)
    packet_parts_dir = artifact_paths.tmp_dir / "packet_parts"
    packet_parts_dir.mkdir(parents=True, exist_ok=True)
    extraction_state = PacketExtractionState(
        part_paths=[],
        packet_columns=_empty_packet_columns(),
        second_buckets={},
    )
    with progress_bar(
        total=ingest_manifest.height,
        desc=f"{config.dataset.dataset_id}: packet extraction",
        unit="file",
    ) as bar:
        for file_index, row in enumerate(ingest_manifest.iter_rows(named=True), start=1):
            staged_file = Path(str(row["staged_file"]))
            file_start = perf_counter()
            packet_count_before = extraction_state.total_packets
            emit_runtime_event(
                f"[dataset {config.dataset.dataset_id}] packet extraction "
                f"[{file_index}/{ingest_manifest.height}] {staged_file.name} starting"
            )
            _extract_packets_from_file(
                extraction_state=extraction_state,
                packet_parts_dir=packet_parts_dir,
                dataset_id=config.dataset.dataset_id,
                staged_file=staged_file,
                capture_format=CaptureFormat(str(row["capture_format"])),
                source_discovery_index=int(row["source_discovery_index"]),
                source_member_index=int(row["source_member_index"]),
                bucket_seconds=config.sampling.bucket_seconds,
            )
            bar.update(1)
            file_elapsed = perf_counter() - file_start
            extracted_packets = extraction_state.total_packets - packet_count_before
            emit_runtime_event(
                f"[dataset {config.dataset.dataset_id}] packet extraction "
                f"[{file_index}/{ingest_manifest.height}] {staged_file.name} completed in "
                f"{format_elapsed(file_elapsed)} with {extracted_packets} packets"
            )

    _flush_packet_batch(extraction_state=extraction_state, packet_parts_dir=packet_parts_dir, dataset_id=config.dataset.dataset_id)
    if not extraction_state.part_paths:
        raise ValueError("Packet extraction found no packets in the staged capture files.")

    stream_copy_parquet_parts(
        input_paths=tuple(extraction_state.part_paths),
        output_path=artifact_paths.packets,
    )
    _build_packet_seconds_frame(
        dataset_id=config.dataset.dataset_id,
        bucket_seconds=config.sampling.bucket_seconds,
        second_buckets=extraction_state.second_buckets or {},
    ).write_parquet(artifact_paths.packet_seconds)

    metadata_frame = pl.DataFrame(
        [
            {
                "dataset_id": config.dataset.dataset_id,
                "source_file_count": ingest_manifest.height,
                "total_packets": extraction_state.total_packets,
                "flow_eligible_packets": extraction_state.flow_eligible_packets,
                "flow_ineligible_packets": extraction_state.total_packets - extraction_state.flow_eligible_packets,
                "packet_second_bucket_count": len(extraction_state.second_buckets or {}),
                "sampling_bucket_seconds": config.sampling.bucket_seconds,
                "earliest_timestamp": _timestamp_from_us(extraction_state.earliest_timestamp_us),
                "latest_timestamp": _timestamp_from_us(extraction_state.latest_timestamp_us),
            }
        ]
    )
    metadata_frame.write_parquet(artifact_paths.packet_extraction_manifest)
    _cleanup_packet_parts(packet_parts_dir)

    return artifact_paths.packets, artifact_paths.packet_seconds, artifact_paths.packet_extraction_manifest


def _extract_packets_from_file(
    *,
    extraction_state: PacketExtractionState,
    packet_parts_dir: Path,
    dataset_id: str,
    staged_file: Path,
    capture_format: CaptureFormat,
    source_discovery_index: int,
    source_member_index: int,
    bucket_seconds: int,
) -> None:
    packet_reader = _build_packet_reader(staged_file, capture_format)
    source_file = str(staged_file)
    file_size_bytes = staged_file.stat().st_size

    with staged_file.open("rb") as handle, progress_bar(
        total=max(file_size_bytes, 1),
        desc=f"{dataset_id}: {staged_file.name}",
        unit="B",
        leave=False,
        unit_scale=True,
        unit_divisor=1024,
    ) as file_bar:
        reported_offset = 0
        for source_packet_index, packet in enumerate(packet_reader(handle), start=1):
            row = _build_packet_row(
                dataset_id=dataset_id,
                source_file=source_file,
                source_discovery_index=source_discovery_index,
                source_member_index=source_member_index,
                source_packet_index=source_packet_index,
                timestamp_seconds=packet.timestamp_seconds,
                packet_bytes=packet.packet_bytes,
                captured_len=packet.captured_len,
                wire_len=packet.wire_len,
            )
            _append_packet_row(extraction_state.packet_columns, row, extraction_state.next_packet_index)
            _update_packet_second_counts(
                second_buckets=extraction_state.second_buckets,
                timestamp_us=int(row["timestamp_us"]),
                packet_index=extraction_state.next_packet_index,
                flow_eligible=bool(row["flow_eligible"]),
                bucket_seconds=bucket_seconds,
            )
            extraction_state.total_packets += 1
            extraction_state.flow_eligible_packets += int(bool(row["flow_eligible"]))
            extraction_state.earliest_timestamp_us = _update_min_timestamp(
                extraction_state.earliest_timestamp_us,
                int(row["timestamp_us"]),
            )
            extraction_state.latest_timestamp_us = _update_max_timestamp(
                extraction_state.latest_timestamp_us,
                int(row["timestamp_us"]),
            )
            extraction_state.next_packet_index += 1
            if len(extraction_state.packet_columns["packet_index"]) >= PACKET_BATCH_SIZE:
                _flush_packet_batch(
                    extraction_state=extraction_state,
                    packet_parts_dir=packet_parts_dir,
                    dataset_id=dataset_id,
                )
                current_offset = min(handle.tell(), file_size_bytes)
                if current_offset > reported_offset:
                    file_bar.update(current_offset - reported_offset)
                    reported_offset = current_offset

        final_offset = min(handle.tell(), file_size_bytes)
        if final_offset > reported_offset:
            file_bar.update(final_offset - reported_offset)
            reported_offset = final_offset
        if file_size_bytes > reported_offset:
            file_bar.update(file_size_bytes - reported_offset)


def _build_packet_reader(staged_file: Path, capture_format: CaptureFormat):
    if capture_format == CaptureFormat.PCAP:
        return _iter_pcap_packets
    if capture_format == CaptureFormat.PCAPNG:
        return _iter_pcapng_packets
    raise ValueError(f"Unsupported capture format for packet extraction: {staged_file}")


def _iter_pcap_packets(handle: BinaryIO) -> Iterator[ParsedPacket]:
    import dpkt

    header_bytes = _read_required(handle, dpkt.pcap.FileHdr.__hdr_len__, "pcap file header")
    file_header = dpkt.pcap.FileHdr(header_bytes)
    magic = file_header.magic
    if magic not in dpkt.pcap.MAGIC_TO_PKT_HDR:
        raise ValueError("invalid tcpdump header")

    packet_header_cls = dpkt.pcap.MAGIC_TO_PKT_HDR[magic]
    divisor = (
        Decimal("1E9")
        if magic in (dpkt.pcap.TCPDUMP_MAGIC_NANO, dpkt.pcap.PMUDPCT_MAGIC_NANO)
        else Decimal("1E6")
    )
    while True:
        packet_header_bytes = handle.read(packet_header_cls.__hdr_len__)
        if not packet_header_bytes:
            break
        if len(packet_header_bytes) < packet_header_cls.__hdr_len__:
            raise ValueError("truncated pcap packet header")
        packet_header = packet_header_cls(packet_header_bytes)
        packet_bytes = _read_required(handle, int(packet_header.caplen), "pcap packet bytes")
        timestamp = Decimal(int(packet_header.tv_sec)) + (Decimal(int(packet_header.tv_usec)) / divisor)
        yield ParsedPacket(
            timestamp_seconds=float(timestamp),
            packet_bytes=packet_bytes,
            captured_len=int(packet_header.caplen),
            wire_len=int(packet_header.len),
        )


def _iter_pcapng_packets(handle: BinaryIO) -> Iterator[ParsedPacket]:
    import dpkt

    pcapng = dpkt.pcapng
    section_header = pcapng.SectionHeaderBlock()
    header_bytes = _read_required(handle, section_header.__hdr_len__, "pcapng section header")
    section_header.unpack_hdr(header_bytes)
    if section_header.type != pcapng.PCAPNG_BT_SHB:
        raise ValueError("invalid pcapng header: not a SHB")

    if section_header.bom == pcapng.BYTE_ORDER_MAGIC_LE:
        is_little_endian = True
        section_len = pcapng._swap32b(section_header.len)
        section_header = pcapng.SectionHeaderBlockLE(
            header_bytes + _read_required(handle, section_len - section_header.__hdr_len__, "pcapng section header")
        )
    elif section_header.bom == pcapng.BYTE_ORDER_MAGIC:
        is_little_endian = False
        section_header = pcapng.SectionHeaderBlock(
            header_bytes
            + _read_required(handle, section_header.len - section_header.__hdr_len__, "pcapng section header")
        )
    else:
        raise ValueError("unknown pcapng endianness")

    if section_header.v_major != pcapng.PCAPNG_VERSION_MAJOR:
        raise ValueError(f"unknown pcapng version {section_header.v_major}.{section_header.v_minor}")

    unpack_format = "<II" if is_little_endian else ">II"
    interface_block = None
    while True:
        block_header = handle.read(8)
        if not block_header:
            break
        if len(block_header) < 8:
            raise ValueError("truncated pcapng block header")
        block_type, block_len = pcapng.struct_unpack(unpack_format, block_header)
        block_bytes = block_header + _read_required(handle, block_len - 8, "pcapng block")
        if block_type == pcapng.PCAPNG_BT_IDB:
            interface_block = (
                pcapng.InterfaceDescriptionBlockLE(block_bytes)
                if is_little_endian
                else pcapng.InterfaceDescriptionBlock(block_bytes)
            )
            break

    if interface_block is None:
        raise ValueError("pcapng IDB not found")

    divisor = float(1e6)
    timestamp_offset = 0
    for option in interface_block.opts:
        if option.code == pcapng.PCAPNG_OPT_IF_TSRESOL:
            option_value = pcapng.struct_unpack("b", option.data)[0]
            power_base = 2 if option_value & 0b10000000 else 10
            divisor = float(power_base ** (option_value & 0b01111111))
        elif option.code == pcapng.PCAPNG_OPT_IF_TSOFFSET:
            timestamp_offset = pcapng.struct_unpack("<q" if is_little_endian else ">q", option.data)[0]

    while True:
        block_header = handle.read(8)
        if not block_header:
            break
        if len(block_header) < 8:
            raise ValueError("truncated pcapng block header")
        block_type, block_len = pcapng.struct_unpack(unpack_format, block_header)
        block_bytes = block_header + _read_required(handle, block_len - 8, "pcapng block")
        if block_type == pcapng.PCAPNG_BT_EPB:
            packet_block = (
                pcapng.EnhancedPacketBlockLE(block_bytes)
                if is_little_endian
                else pcapng.EnhancedPacketBlock(block_bytes)
            )
        elif block_type == pcapng.PCAPNG_BT_PB:
            packet_block = pcapng.PacketBlockLE(block_bytes) if is_little_endian else pcapng.PacketBlock(block_bytes)
        else:
            continue

        timestamp = timestamp_offset + (((packet_block.ts_high << 32) | packet_block.ts_low) / divisor)
        yield ParsedPacket(
            timestamp_seconds=float(timestamp),
            packet_bytes=bytes(packet_block.pkt_data),
            captured_len=int(packet_block.caplen),
            wire_len=int(packet_block.pkt_len),
        )


def _read_required(handle: BinaryIO, size: int, description: str) -> bytes:
    if size < 0:
        raise ValueError(f"Invalid negative byte count while reading {description}: {size}")
    if size == 0:
        return b""
    data = handle.read(size)
    if len(data) != size:
        raise ValueError(f"Truncated capture while reading {description}: expected {size} bytes, got {len(data)}.")
    return data


def _empty_packet_columns() -> dict[str, list[object]]:
    return {column_name: [] for column_name in PACKET_COLUMN_SCHEMA}


def _append_packet_row(
    packet_columns: dict[str, list[object]],
    row: dict[str, object],
    packet_index: int,
) -> None:
    packet_columns["packet_index"].append(packet_index)
    for column_name in PACKET_COLUMN_SCHEMA:
        if column_name == "packet_index":
            continue
        packet_columns[column_name].append(row[column_name])


def _build_packet_row(
    *,
    dataset_id: str,
    source_file: str,
    source_discovery_index: int,
    source_member_index: int,
    source_packet_index: int,
    timestamp_seconds: float,
    packet_bytes: bytes,
    captured_len: int,
    wire_len: int,
) -> dict[str, object]:
    import dpkt

    timestamp_us = int(round(timestamp_seconds * 1_000_000))

    src_ip: str | None = None
    dst_ip: str | None = None
    src_port: int | None = None
    dst_port: int | None = None
    tcp_flags: str | None = None
    flow_eligible = False
    flow_ineligible_reason: str | None = None

    ethernet_frame = dpkt.ethernet.Ethernet(packet_bytes)
    if isinstance(ethernet_frame.data, dpkt.ip.IP):
        ip_layer = ethernet_frame.data
        src_ip = socket.inet_ntoa(ip_layer.src)
        dst_ip = socket.inet_ntoa(ip_layer.dst)
    elif isinstance(ethernet_frame.data, dpkt.ip6.IP6):
        ip_layer = ethernet_frame.data
        src_ip = socket.inet_ntop(socket.AF_INET6, ip_layer.src)
        dst_ip = socket.inet_ntop(socket.AF_INET6, ip_layer.dst)
    else:
        ip_layer = None

    if ip_layer is not None and isinstance(ip_layer.data, dpkt.tcp.TCP):
        transport = ip_layer.data
        protocol = "tcp"
        src_port = int(transport.sport)
        dst_port = int(transport.dport)
        tcp_flags = str(transport.flags)
        flow_eligible = True
    elif ip_layer is not None and isinstance(ip_layer.data, dpkt.udp.UDP):
        transport = ip_layer.data
        protocol = "udp"
        src_port = int(transport.sport)
        dst_port = int(transport.dport)
        flow_eligible = True
    else:
        protocol = _infer_protocol_name(ethernet_frame, ip_layer)
        if ip_layer is None:
            flow_ineligible_reason = "missing_ip_layer"
        else:
            flow_ineligible_reason = "unsupported_transport_for_default_5tuple"

    return {
        "dataset_id": dataset_id,
        "source_discovery_index": source_discovery_index,
        "source_member_index": source_member_index,
        "source_file": source_file,
        "source_packet_index": source_packet_index,
        "timestamp_us": timestamp_us,
        "captured_len": captured_len,
        "wire_len": wire_len,
        "protocol": protocol,
        "src_ip": src_ip,
        "dst_ip": dst_ip,
        "src_port": src_port,
        "dst_port": dst_port,
        "tcp_flags": tcp_flags,
        "flow_eligible": flow_eligible,
        "flow_ineligible_reason": flow_ineligible_reason,
    }


def _flush_packet_batch(
    *,
    extraction_state: PacketExtractionState,
    packet_parts_dir: Path,
    dataset_id: str,
) -> None:
    batch_size = len(extraction_state.packet_columns["packet_index"])
    if batch_size == 0:
        return

    packet_parts_dir.mkdir(parents=True, exist_ok=True)
    part_path = packet_parts_dir / f"{dataset_id}_packet_part_{extraction_state.next_part_index:06d}.parquet"
    _build_packet_frame(extraction_state.packet_columns).write_parquet(part_path)
    extraction_state.part_paths.append(part_path)
    extraction_state.next_part_index += 1
    extraction_state.packet_columns = _empty_packet_columns()


def _build_packet_frame(packet_columns: dict[str, list[object]]):
    import polars as pl

    return (
        pl.DataFrame(
            packet_columns,
            schema=PACKET_COLUMN_SCHEMA,
        )
        .with_columns(
            pl.col("packet_index").cast(pl.Int64),
            pl.col("source_discovery_index").cast(pl.Int64),
            pl.col("source_member_index").cast(pl.Int64),
            pl.col("source_packet_index").cast(pl.Int64),
            pl.col("timestamp_us").cast(pl.Int64),
            pl.col("timestamp_us")
            .cast(pl.Datetime(time_unit="us"))
            .dt.replace_time_zone("UTC")
            .alias("timestamp"),
            pl.col("captured_len").cast(pl.Int64),
            pl.col("wire_len").cast(pl.Int64),
        )
        .select(
            "dataset_id",
            "source_discovery_index",
            "source_member_index",
            "source_file",
            "packet_index",
            "source_packet_index",
            "timestamp_us",
            "timestamp",
            "captured_len",
            "wire_len",
            "protocol",
            "src_ip",
            "dst_ip",
            "src_port",
            "dst_port",
            "tcp_flags",
            "flow_eligible",
            "flow_ineligible_reason",
        )
    )


def _cleanup_packet_parts(packet_parts_dir: Path) -> None:
    if not packet_parts_dir.exists():
        return
    for path in sorted(packet_parts_dir.glob("*.parquet")):
        path.unlink()
    packet_parts_dir.rmdir()


def _timestamp_from_us(timestamp_us: int | None) -> datetime | None:
    if timestamp_us is None:
        return None
    return datetime.fromtimestamp(timestamp_us / 1_000_000, tz=timezone.utc)


def _update_min_timestamp(current_value: int | None, candidate: int) -> int:
    if current_value is None:
        return candidate
    return min(current_value, candidate)


def _update_max_timestamp(current_value: int | None, candidate: int) -> int:
    if current_value is None:
        return candidate
    return max(current_value, candidate)


def _update_packet_second_counts(
    *,
    second_buckets: dict[int, PacketSecondStats] | None,
    timestamp_us: int,
    packet_index: int,
    flow_eligible: bool,
    bucket_seconds: int,
) -> None:
    if second_buckets is None:
        return

    bucket_width_us = bucket_seconds * 1_000_000
    second_start_timestamp_us = (timestamp_us // bucket_width_us) * bucket_width_us
    bucket = second_buckets.setdefault(second_start_timestamp_us, PacketSecondStats())
    bucket.packet_count += 1
    bucket.flow_eligible_packet_count += int(flow_eligible)
    if bucket.first_packet_index is None:
        bucket.first_packet_index = packet_index
    bucket.last_packet_index = packet_index


def _build_packet_seconds_frame(
    *,
    dataset_id: str,
    bucket_seconds: int,
    second_buckets: dict[int, PacketSecondStats],
):
    bucket_width_us = bucket_seconds * 1_000_000
    rows = [
        {
            "dataset_id": dataset_id,
            "second_start_timestamp_us": second_start_timestamp_us,
            "second_end_timestamp_us": second_start_timestamp_us + bucket_width_us,
            "packet_count": stats.packet_count,
            "flow_eligible_packet_count": stats.flow_eligible_packet_count,
            "first_packet_index": stats.first_packet_index,
            "last_packet_index": stats.last_packet_index,
        }
        for second_start_timestamp_us, stats in sorted(second_buckets.items())
    ]
    return pl.DataFrame(rows, schema=PACKET_SECOND_SCHEMA, orient="row")


def _infer_protocol_name(ethernet_frame, ip_layer) -> str:
    import dpkt

    if ip_layer is None:
        if isinstance(ethernet_frame.data, dpkt.arp.ARP):
            return "arp"
        return "non_ip"

    if hasattr(ip_layer, "proto"):
        return f"ip_proto_{int(ip_layer.proto)}"
    if hasattr(ip_layer, "nh"):
        return f"ipv6_next_header_{int(ip_layer.nh)}"

    return ethernet_frame.data.__class__.__name__.lower()
