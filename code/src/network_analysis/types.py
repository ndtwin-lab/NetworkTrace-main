"""Shared types used across pipeline modules."""

from dataclasses import dataclass
from enum import StrEnum


class SizeBasis(StrEnum):
    """Explicit size bases supported by the pipeline."""

    PACKETS = "packets"
    BYTES = "bytes"
    BOTH = "both"


class SamplingMethod(StrEnum):
    """Sampling methods available to later modules."""

    GLOBAL_SYSTEMATIC = "global_systematic"


class MetricVersion(StrEnum):
    """Supported metric contracts."""

    V3_FRAGMENTATION = "v3_fragmentation"


class QuotaRounding(StrEnum):
    """Supported quota-rounding rules."""

    NOT_APPLICABLE = "not_applicable"


class PacketSelector(StrEnum):
    """Supported packet selectors."""

    FIRST_PACKET_IN_BLOCK = "first_packet_in_block"


class GpuMode(StrEnum):
    """Supported GPU execution modes."""

    OFF = "off"
    LOW_RISK_ONLY = "low_risk_only"


class SamplingMemoryMode(StrEnum):
    """Sampling-runtime memory profiles."""

    STANDARD = "standard"
    AUTO = "auto"
    LOW_MEMORY = "low_memory"


class ByteBasis(StrEnum):
    """Supported byte definitions for flow-size accounting."""

    CAPTURED_LEN = "captured_len"
    WIRE_LEN = "wire_len"


class CaptureFormat(StrEnum):
    """Packet capture formats supported by the MVP."""

    PCAP = "pcap"
    PCAPNG = "pcapng"


class CompressionType(StrEnum):
    """Compression wrappers supported by the MVP ingest module."""

    NONE = "none"
    GZIP = "gzip"
    XZ = "xz"
    ZIP = "zip"
    RAR = "rar"


class ArtifactKind(StrEnum):
    """High-level artifact types emitted by pipeline modules."""

    DIRECTORY = "directory"
    TABLE = "table"
    CAPTURE = "capture"
    PLOT = "plot"


class ModuleName(StrEnum):
    """Named pipeline modules used in code and documentation."""

    DATASET_REGISTRY = "dataset_registry"
    INGEST = "ingest"
    PACKET_EXTRACTION = "packet_extraction"
    FLOW_CONSTRUCTION = "flow_construction"
    SAMPLING_PLAN = "sampling_plan"
    SAMPLING = "sampling"
    FRAGMENT_MAPPING = "fragment_mapping"
    METRICS = "metrics"
    PLOT_QUERY = "plot_query"
    PLOTTING = "plotting"


@dataclass(frozen=True)
class TableColumn:
    """Column-level schema metadata for documented tabular outputs."""

    name: str
    dtype: str
    description: str
    required: bool = True


@dataclass(frozen=True)
class TableSchema:
    """A documented schema for an expected Parquet or tabular artifact."""

    name: str
    format: str
    columns: tuple[TableColumn, ...]


@dataclass(frozen=True)
class ArtifactContract:
    """An artifact emitted by a pipeline module."""

    name: str
    relative_path_template: str
    format: str
    description: str
    kind: ArtifactKind = ArtifactKind.TABLE
