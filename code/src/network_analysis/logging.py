"""Lightweight runtime feedback helpers for local pipeline execution."""

from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import sys
from time import perf_counter

try:  # pragma: no cover - tqdm is optional at import time
    from tqdm.auto import tqdm
except ImportError:  # pragma: no cover - fallback remains usable without tqdm
    tqdm = None


class _NoOpProgressBar:
    """Fallback progress-bar interface used when tqdm output is disabled."""

    def update(self, _: int = 1) -> None:
        return None

    def close(self) -> None:
        return None


class _TextProgressBar:
    """Text-only progress fallback when tqdm is unavailable."""

    def __init__(self, *, total: int, desc: str, unit: str, **_: object) -> None:
        self.total = total
        self.desc = desc
        self.unit = unit
        self.current = 0
        self.started_at = perf_counter()
        print(
            f"[progress] {self.desc}: 0/{self.total} {self.unit} (0.0%) elapsed 0.00s eta --",
            file=sys.stderr,
            flush=True,
        )

    def update(self, increment: int = 1) -> None:
        self.current += increment
        elapsed = perf_counter() - self.started_at
        percent = 100.0 if self.total <= 0 else min(100.0, (self.current / self.total) * 100.0)
        remaining = max(self.total - self.current, 0)
        eta_text = "--"
        if self.current > 0 and remaining > 0:
            eta_text = format_elapsed((elapsed / self.current) * remaining)
        print(
            f"[progress] {self.desc}: {self.current}/{self.total} {self.unit} "
            f"({percent:.1f}%) elapsed {format_elapsed(elapsed)} eta {eta_text}",
            file=sys.stderr,
            flush=True,
        )

    def close(self) -> None:
        return None


_runtime_log_path: Path | None = None


def format_elapsed(seconds: float) -> str:
    """Render an elapsed duration in a compact human-readable form."""

    if seconds < 60:
        return f"{seconds:.2f}s"

    minutes, remaining_seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{int(minutes)}m {remaining_seconds:05.2f}s"

    hours, remaining_minutes = divmod(int(minutes), 60)
    return f"{hours}h {remaining_minutes:02d}m {remaining_seconds:05.2f}s"


def progress_is_enabled() -> bool:
    """Return whether tqdm progress bars should be rendered for this run."""

    env_value = os.getenv("NETWORK_ANALYSIS_PROGRESS")
    if env_value is not None:
        return env_value.strip().lower() not in {"0", "false", "no", "off"}
    return sys.stderr.isatty()


def emit_runtime_event(message: str) -> None:
    """Emit a timing or progress event without corrupting active tqdm bars."""

    if _runtime_log_path is not None:
        _runtime_log_path.parent.mkdir(parents=True, exist_ok=True)
        with _runtime_log_path.open("a", encoding="utf-8") as handle:
            handle.write(message)
            handle.write("\n")

    if tqdm is not None and progress_is_enabled():
        tqdm.write(message, file=sys.stderr)
        return

    print(message, file=sys.stderr, flush=True)


@contextmanager
def runtime_log_sink(path: str | Path):
    """Persist runtime events to a log file while still emitting them to stderr."""

    global _runtime_log_path

    target_path = Path(path)
    previous_path = _runtime_log_path
    _runtime_log_path = target_path
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text("", encoding="utf-8")
    try:
        yield target_path
    finally:
        _runtime_log_path = previous_path


@contextmanager
def progress_bar(*, total: int, desc: str, unit: str, leave: bool = False, **kwargs: object):
    """Yield a tqdm progress bar when terminal output supports it."""

    if not progress_is_enabled():
        yield _NoOpProgressBar()
        return

    if tqdm is None:
        yield _TextProgressBar(total=total, desc=desc, unit=unit, **kwargs)
        return

    bar = tqdm(
        total=total,
        desc=desc,
        unit=unit,
        leave=leave,
        dynamic_ncols=True,
        **kwargs,
    )
    try:
        yield bar
    finally:
        bar.close()
