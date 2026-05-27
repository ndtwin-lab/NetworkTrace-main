"""Canonical local wrapper for the active pipeline-v3 entrypoint."""

from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"

if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from network_analysis.runtime import main_entry


if __name__ == "__main__":
    main_entry()
