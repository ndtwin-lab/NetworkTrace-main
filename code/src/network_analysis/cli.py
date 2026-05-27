"""Command-line parser for the active pipeline-v3 runtime."""

from __future__ import annotations

import argparse
from pathlib import Path

from .config import DEFAULT_DATASET_TEMPLATE_PATH, DEFAULT_RUN_CONFIG_PATH


def build_parser() -> argparse.ArgumentParser:
    """Build the canonical pipeline-v3 parser."""

    parser = argparse.ArgumentParser(
        prog="network-analysis",
        description="Dataset-root pipeline entrypoint for the active pipeline-v3 architecture.",
    )
    parser.add_argument(
        "--datasets-root",
        type=Path,
        default=Path("datasets"),
        help="Dataset root containing one immediate child folder per dataset.",
    )
    parser.add_argument(
        "--run-config",
        type=Path,
        default=DEFAULT_RUN_CONFIG_PATH,
        help="Path to the run-level pipeline-v3 config file.",
    )
    parser.add_argument(
        "--dataset-template",
        type=Path,
        default=DEFAULT_DATASET_TEMPLATE_PATH,
        help="Path to the read-only dataset template file.",
    )
    parser.add_argument(
        "command",
        nargs="?",
        choices=("validate-config", "plan", "clean", "metrics", "baseline", "run"),
        default="run",
        help="Run mode. Defaults to run.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Resolve the dataset plan without executing module logic.",
    )
    return parser


__all__ = ["build_parser"]
