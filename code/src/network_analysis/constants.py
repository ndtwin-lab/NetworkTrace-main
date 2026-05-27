"""Repository-wide constant values for the active pipeline."""

from pathlib import Path

from .types import GpuMode, MetricVersion, PacketSelector, QuotaRounding, SamplingMemoryMode, SamplingMethod

DEFAULT_FLOW_KEY_FIELDS = (
    "src_ip",
    "dst_ip",
    "src_port",
    "dst_port",
    "protocol",
)
DEFAULT_INACTIVITY_TIMEOUT_SECONDS = 15
DEFAULT_DURATION_COHORT_SPLIT_SECONDS = 15
DEFAULT_METRIC_VERSION = MetricVersion.V3_FRAGMENTATION.value
DEFAULT_SAMPLING_RATES = (1,)
DEFAULT_SAMPLING_METHOD = SamplingMethod.GLOBAL_SYSTEMATIC.value
DEFAULT_SAMPLING_BUCKET_SECONDS = 1
DEFAULT_SAMPLING_QUOTA_ROUNDING = QuotaRounding.NOT_APPLICABLE.value
DEFAULT_SAMPLING_SELECTOR = PacketSelector.FIRST_PACKET_IN_BLOCK.value
DEFAULT_SIZE_BASIS = "packets"
DEFAULT_BYTE_BASIS = "wire_len"
DEFAULT_GPU_MODE = GpuMode.OFF.value
DEFAULT_SAMPLING_MEMORY_MODE = SamplingMemoryMode.AUTO.value
PREFERRED_TABULAR_FORMAT = "parquet"
CANONICAL_SPEC_PATH = Path("docs/frozen/pipeline-mvp.md")
