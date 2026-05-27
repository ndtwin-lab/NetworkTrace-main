"""Plotting module implementation."""

from __future__ import annotations

from io import StringIO
from math import log10
from pathlib import Path
import shutil

from .artifacts import build_artifact_paths
from .base import ModuleContract
from .config import PipelineConfig
from .plot_query import (
    PLOT_QUERY_DEFINITIONS,
    PlotQueryDefinition,
    discover_saved_plot_query_datasets,
)
from .types import ArtifactContract, ArtifactKind, ModuleName

FIGURE_STYLE = {
    "figure_face": "#f8f6f1",
    "axes_face": "#fcfbf7",
    "text_primary": "#111",
    "text_secondary": "#444",
    "text_value": "#1f2937",
    "grid": "#d9d9d9",
    "spine": "#222",
}

BAR_STYLE = {
    "fill": "#1d4ed8",
    "stroke": "#1e3a8a",
}

HISTOGRAM_STYLE = {
    "fill": "#0b7285",
    "stroke": "#083344",
}

SCATTER_STYLE = {
    "color": "#c2410c",
    "edgecolor": "#7c2d12",
}
SCATTER_DENSE_POINT_COUNT = 50_000
SCATTER_RASTERIZED_POINT_COUNT = 100_000

MODULE_CONTRACT = ModuleContract(
    name=ModuleName.PLOTTING,
    description="Render the configured plot family from plot-query parquet tables.",
    inputs=(
        "plot-query parquet tables",
        "plot enablement",
    ),
    outputs=(
        ArtifactContract(
            name="plots",
            relative_path_template="results/{dataset_id}/plots/",
            format="svg",
            description="Static plots rendered from plot-query tables.",
            kind=ArtifactKind.DIRECTORY,
        ),
    ),
    implemented=True,
)

QUERY_REQUIRED_COLUMNS = {
    "rate_line": (
        "dataset_id",
        "plot_id",
        "plot_kind",
        "sampling_rate",
        "value",
        "baseline_flow_count",
        "detected_flow_count",
    ),
    "rate_bar": (
        "dataset_id",
        "plot_id",
        "plot_kind",
        "sampling_rate",
        "value",
        "baseline_flow_count",
        "detected_flow_count",
    ),
    "histogram": (
        "dataset_id",
        "plot_id",
        "plot_kind",
        "sampling_rate",
        "bin_index",
        "bin_start",
        "bin_end",
        "value",
        "defined_flow_count",
        "size_basis",
    ),
    "scatter": (
        "dataset_id",
        "plot_id",
        "plot_kind",
        "sampling_rate",
        "x_value",
        "y_value",
        "defined_flow_count",
        "size_basis",
    ),
}


def _create_svg_figure(*, width_inches: float, height_inches: float):
    import matplotlib as mpl
    from matplotlib.backends.backend_svg import FigureCanvasSVG
    from matplotlib.figure import Figure

    mpl.rcParams["svg.fonttype"] = "none"
    mpl.rcParams["axes.unicode_minus"] = False

    figure = Figure(figsize=(width_inches, height_inches), dpi=100, facecolor=FIGURE_STYLE["figure_face"])
    FigureCanvasSVG(figure)
    return figure


def _figure_to_svg(figure) -> str:
    import matplotlib as mpl

    svg_buffer = StringIO()
    with mpl.rc_context(
        {
            "svg.fonttype": "none",
            "axes.unicode_minus": False,
            "font.family": "DejaVu Sans",
        }
    ):
        figure.savefig(
            svg_buffer,
            format="svg",
            facecolor=figure.get_facecolor(),
            edgecolor="none",
            metadata={
                "Date": "1970-01-01T00:00:00",
                "Creator": "network_analysis.plotting",
            },
        )
    return svg_buffer.getvalue()


def _configure_axes(ax) -> None:
    ax.set_facecolor(FIGURE_STYLE["axes_face"])
    ax.set_axisbelow(True)
    ax.grid(axis="y", color=FIGURE_STYLE["grid"], linewidth=0.8)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color(FIGURE_STYLE["spine"])
    ax.spines["bottom"].set_color(FIGURE_STYLE["spine"])
    ax.tick_params(colors=FIGURE_STYLE["spine"], labelsize=10)
    ax.xaxis.label.set_color(FIGURE_STYLE["spine"])
    ax.yaxis.label.set_color(FIGURE_STYLE["spine"])


def _configure_figure_text(*, figure, title: str, subtitle: str) -> None:
    figure.text(
        0.06,
        0.955,
        title,
        ha="left",
        va="top",
        fontsize=18,
        fontweight="bold",
        color=FIGURE_STYLE["text_primary"],
    )
    figure.text(
        0.06,
        0.905,
        subtitle,
        ha="left",
        va="top",
        fontsize=11,
        color=FIGURE_STYLE["text_secondary"],
    )


def _symlog_linthresh(values: list[float]) -> float:
    numeric_values = _numeric_values(values)
    if numeric_values.size == 0:
        return 1.0
    import numpy as np

    nonzero_values = np.abs(numeric_values[np.abs(numeric_values) > 1e-12])
    if nonzero_values.size == 0:
        return 1.0
    smallest = float(nonzero_values.min())
    return max(smallest, 1e-9)


def _apply_symlog_axis(ax, *, axis: str, values: list[float]) -> None:
    numeric_values = _numeric_values(values)
    if numeric_values.size == 0:
        return
    import numpy as np

    if not bool(np.any(np.abs(numeric_values) > 1e-12)):
        return
    linthresh = _symlog_linthresh(numeric_values)
    if axis == "x":
        ax.set_xscale("symlog", linthresh=linthresh, linscale=1.0, base=10)
    elif axis == "y":
        ax.set_yscale("symlog", linthresh=linthresh, linscale=1.0, base=10)
    else:
        raise ValueError(f"Unsupported axis selector: {axis}")


def _axis_scale_mode(values: list[float]) -> str | None:
    numeric_values = _numeric_values(values)
    if numeric_values.size == 0:
        return None
    import numpy as np

    nonzero_values = numeric_values[np.abs(numeric_values) > 1e-12]
    if nonzero_values.size == 0:
        return None
    if nonzero_values.size == numeric_values.size and bool(np.all(nonzero_values > 0)):
        return "log"
    return "symlog"


def _apply_log_based_axis(ax, *, axis: str, values: list[float]) -> str | None:
    scale_mode = _axis_scale_mode(values)
    if scale_mode is None:
        return None
    if scale_mode == "log":
        if axis == "x":
            ax.set_xscale("log", base=10)
        elif axis == "y":
            ax.set_yscale("log", base=10)
        else:
            raise ValueError(f"Unsupported axis selector: {axis}")
        return scale_mode
    _apply_symlog_axis(ax, axis=axis, values=values)
    return scale_mode


def describe_module() -> ModuleContract:
    """Return the static module contract."""

    return MODULE_CONTRACT


def run_module(config: PipelineConfig) -> Path:
    """Render the full plot family from the plot-query outputs."""

    artifact_paths = build_artifact_paths(config)
    shutil.rmtree(artifact_paths.plots_dir, ignore_errors=True)
    generated_paths = render_plots_from_query_dir(
        plot_query_dir=artifact_paths.plot_query_dir,
        plots_dir=artifact_paths.plots_dir,
        dataset_id=config.dataset.dataset_id,
    )
    primary_output_path = artifact_paths.plots_dir / "short_flow_detection_rate.svg"
    if primary_output_path not in generated_paths:
        raise ValueError("Plotting did not produce the required short-flow detection figure.")
    return primary_output_path


def discover_result_datasets(results_root: Path) -> tuple[str, ...]:
    """Return every dataset directory currently present under results/."""

    if not results_root.exists():
        return ()
    return tuple(sorted(path.name for path in results_root.iterdir() if path.is_dir()))


def discover_saved_plot_datasets(results_root: Path) -> tuple[str, ...]:
    """Return dataset ids that already have saved plot-query tables."""

    return discover_saved_plot_query_datasets(results_root)


def replot_saved_results(
    *,
    results_root: Path,
    dataset_id: str,
    clear_existing: bool = False,
) -> tuple[Path, ...]:
    """Render plots for one dataset directly from the saved plot-query tables."""

    plot_query_dir = results_root / dataset_id / "tables" / "plot_query"
    plots_dir = results_root / dataset_id / "plots"
    temp_plots_dir = results_root / dataset_id / ".plots_replot_tmp"
    shutil.rmtree(temp_plots_dir, ignore_errors=True)
    temp_plots_dir.mkdir(parents=True, exist_ok=True)
    try:
        _validate_plot_query_layout(plot_query_dir)
        _render_plot_query_tables(
            plot_query_dir=plot_query_dir,
            plots_dir=temp_plots_dir,
            dataset_id=dataset_id,
        )
        if clear_existing:
            return _replace_plots_directory_atomically(
                rendered_plots_dir=temp_plots_dir,
                plots_dir=plots_dir,
            )
        return _merge_rendered_plots(
            rendered_plots_dir=temp_plots_dir,
            plots_dir=plots_dir,
        )
    finally:
        shutil.rmtree(temp_plots_dir, ignore_errors=True)


def render_plots_from_query_dir(
    *,
    plot_query_dir: Path,
    plots_dir: Path,
    dataset_id: str,
) -> tuple[Path, ...]:
    """Render SVG plots from the plot-query directory."""

    _validate_plot_query_layout(plot_query_dir)
    return _render_plot_query_tables(
        plot_query_dir=plot_query_dir,
        plots_dir=plots_dir,
        dataset_id=dataset_id,
    )


def _render_plot_query_tables(
    *,
    plot_query_dir: Path,
    plots_dir: Path,
    dataset_id: str,
) -> tuple[Path, ...]:
    plots_dir.mkdir(parents=True, exist_ok=True)
    generated_paths: list[Path] = []
    rate_dirs = _discover_rate_dirs(plot_query_dir)

    for definition in PLOT_QUERY_DEFINITIONS:
        if definition.per_rate:
            for sampling_rate, rate_dir in rate_dirs:
                plot_query_path = rate_dir / f"{definition.plot_id}.parquet"
                if not plot_query_path.exists():
                    continue
                frame = _load_plot_query_frame(
                    plot_query_path=plot_query_path,
                    expected_dataset_id=dataset_id,
                    expected_plot_id=definition.plot_id,
                    expected_plot_kind=definition.plot_kind,
                    expected_sampling_rate=sampling_rate,
                )
                output_dir = plots_dir / f"{sampling_rate}x"
                output_dir.mkdir(parents=True, exist_ok=True)
                output_path = output_dir / f"{definition.plot_id}.svg"
                output_path.write_text(
                    _render_plot_query_frame(
                        dataset_id=dataset_id,
                        definition=definition,
                        frame=frame,
                        sampling_rate=sampling_rate,
                    ),
                    encoding="utf-8",
                )
                generated_paths.append(output_path)
            continue

        plot_query_path = plot_query_dir / f"{definition.plot_id}.parquet"
        if not plot_query_path.exists():
            continue
        frame = _load_plot_query_frame(
            plot_query_path=plot_query_path,
            expected_dataset_id=dataset_id,
            expected_plot_id=definition.plot_id,
            expected_plot_kind=definition.plot_kind,
            expected_sampling_rate=None,
        )
        output_path = plots_dir / f"{definition.plot_id}.svg"
        output_path.write_text(
            _render_plot_query_frame(
                dataset_id=dataset_id,
                definition=definition,
                frame=frame,
                sampling_rate=None,
            ),
            encoding="utf-8",
        )
        generated_paths.append(output_path)

    if not generated_paths:
        raise ValueError("Plotting did not produce any SVG outputs.")

    return tuple(sorted(generated_paths))


def _validate_plot_query_layout(plot_query_dir: Path) -> None:
    if not plot_query_dir.exists():
        raise FileNotFoundError(
            f"Plot-query directory is missing. Run {ModuleName.PLOT_QUERY} first: {plot_query_dir}"
        )

    unknown_paths: list[str] = []
    per_rate_map = {definition.plot_id: definition.per_rate for definition in PLOT_QUERY_DEFINITIONS}
    for parquet_path in sorted(plot_query_dir.rglob("*.parquet")):
        plot_id = parquet_path.stem
        try:
            expected_per_rate = per_rate_map[plot_id]
        except KeyError:
            unknown_paths.append(str(parquet_path.relative_to(plot_query_dir)))
            continue

        is_per_rate_path = parquet_path.parent != plot_query_dir
        if is_per_rate_path != expected_per_rate:
            unknown_paths.append(str(parquet_path.relative_to(plot_query_dir)))

    if unknown_paths:
        raise ValueError(
            "Plot-query directory contains unsupported or misplaced parquet files: "
            + ", ".join(unknown_paths)
        )


def _discover_rate_dirs(plot_query_dir: Path) -> tuple[tuple[int, Path], ...]:
    rate_dirs: list[tuple[int, Path]] = []
    for path in sorted(candidate for candidate in plot_query_dir.iterdir() if candidate.is_dir()):
        rate = _parse_rate_dir_name(path.name)
        if rate is None:
            continue
        rate_dirs.append((rate, path))
    return tuple(sorted(rate_dirs))


def _parse_rate_dir_name(name: str) -> int | None:
    if not name.endswith("x"):
        return None
    try:
        rate = int(name[:-1])
    except ValueError:
        return None
    if rate < 1:
        return None
    return rate


def _load_plot_query_frame(
    *,
    plot_query_path: Path,
    expected_dataset_id: str,
    expected_plot_id: str,
    expected_plot_kind: str,
    expected_sampling_rate: int | None,
):
    import polars as pl

    frame = pl.read_parquet(plot_query_path)
    required_columns = QUERY_REQUIRED_COLUMNS[expected_plot_kind]
    missing_columns = sorted(column for column in required_columns if column not in frame.columns)
    if missing_columns:
        raise ValueError(
            f"Plot-query table {plot_query_path} is missing required columns: "
            + ", ".join(missing_columns)
        )

    if frame.is_empty():
        return frame

    dataset_ids = sorted(str(value) for value in frame.get_column("dataset_id").drop_nulls().unique().to_list())
    if dataset_ids != [expected_dataset_id]:
        raise ValueError(
            f"Plot-query dataset_id mismatch for {expected_dataset_id}: found {dataset_ids or ['<missing>']}"
        )

    plot_ids = sorted(str(value) for value in frame.get_column("plot_id").drop_nulls().unique().to_list())
    if plot_ids != [expected_plot_id]:
        raise ValueError(
            f"Plot-query plot_id mismatch for {plot_query_path.name}: found {plot_ids or ['<missing>']}"
        )

    plot_kinds = sorted(str(value) for value in frame.get_column("plot_kind").drop_nulls().unique().to_list())
    accepted_plot_kinds = {expected_plot_kind}
    if expected_plot_kind == "rate_line":
        accepted_plot_kinds.add("rate_bar")
    if len(plot_kinds) != 1 or plot_kinds[0] not in accepted_plot_kinds:
        raise ValueError(
            f"Plot-query plot_kind mismatch for {expected_plot_id}: found {plot_kinds or ['<missing>']}"
        )

    if expected_sampling_rate is not None:
        sampling_rates = sorted(int(value) for value in frame.get_column("sampling_rate").drop_nulls().unique().to_list())
        if sampling_rates != [expected_sampling_rate]:
            raise ValueError(
                f"Plot-query sampling-rate mismatch for {expected_plot_id}: found {sampling_rates or ['<missing>']}"
            )

    return frame


def _render_plot_query_frame(
    *,
    dataset_id: str,
    definition: PlotQueryDefinition,
    frame,
    sampling_rate: int | None,
) -> str:
    if definition.plot_kind in {"rate_bar", "rate_line"}:
        return _render_rate_line_svg(dataset_id=dataset_id, definition=definition, frame=frame)
    if definition.plot_kind == "histogram":
        if sampling_rate is None:
            raise ValueError(f"Histogram plot requires a sampling rate: {definition.plot_id}")
        return _render_histogram_svg(
            dataset_id=dataset_id,
            definition=definition,
            frame=frame,
            sampling_rate=sampling_rate,
        )
    if definition.plot_kind == "scatter":
        if sampling_rate is None:
            raise ValueError(f"Scatter plot requires a sampling rate: {definition.plot_id}")
        return _render_scatter_svg(
            dataset_id=dataset_id,
            definition=definition,
            frame=frame,
            sampling_rate=sampling_rate,
        )
    raise ValueError(f"Unsupported plot kind: {definition.plot_kind}")


def _render_rate_line_svg(*, dataset_id: str, definition: PlotQueryDefinition, frame) -> str:
    if frame.is_empty():
        return _render_empty_plot_svg(dataset_id=dataset_id, title=definition.title)

    from matplotlib.ticker import FuncFormatter

    ordered = frame.sort("sampling_rate")
    rows = ordered.to_dicts()
    sampling_rates = [int(row["sampling_rate"]) for row in rows]
    x_positions = _rate_line_positions(sampling_rates)
    values = [float(row["value"]) for row in rows if row["value"] is not None]
    if not values:
        return _render_empty_plot_svg(dataset_id=dataset_id, title=definition.title)

    figure = _create_svg_figure(width_inches=9.8, height_inches=6.2)
    figure.subplots_adjust(left=0.12, right=0.97, bottom=0.18, top=0.80)
    ax = figure.add_subplot(111)
    _configure_axes(ax)
    ax.set_xlabel(definition.x_label, fontsize=12)
    ax.set_ylabel(definition.y_label, fontsize=12)
    ax.set_xlim(*_rate_line_bounds(x_positions))
    ax.set_xticks(x_positions)
    ax.set_xticklabels([f"1:{rate}" for rate in sampling_rates])

    y_scale_mode = _axis_scale_mode(values)
    if y_scale_mode == "log":
        y_min, y_max = _positive_log_bounds(values)
        ax.set_ylim(y_min, y_max)
    else:
        _, y_max = _value_bounds(values)
        ax.set_ylim(0.0, max(y_max, 1.0))
    _apply_log_based_axis(ax, axis="y", values=values)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: _format_value(value)))

    ax.plot(
        x_positions,
        [float(row["value"]) for row in rows],
        color=BAR_STYLE["fill"],
        linewidth=2.2,
        marker="o",
        markersize=6.5,
        markerfacecolor=BAR_STYLE["fill"],
        markeredgecolor=BAR_STYLE["stroke"],
        markeredgewidth=1.0,
    )

    for x_position, row in zip(x_positions, rows, strict=True):
        value = float(row["value"])
        ax.annotate(
            _format_value(value),
            (x_position, value),
            textcoords="offset points",
            xytext=(0, 8),
            ha="center",
            fontsize=8,
            color=FIGURE_STYLE["text_value"],
        )

    _configure_figure_text(
        figure=figure,
        title=definition.title,
        subtitle=_cross_rate_subtitle(dataset_id=dataset_id, frame=ordered),
    )
    return _figure_to_svg(figure)


def _render_histogram_svg(
    *,
    dataset_id: str,
    definition: PlotQueryDefinition,
    frame,
    sampling_rate: int,
) -> str:
    if frame.is_empty():
        return _render_empty_rate_plot_svg(dataset_id=dataset_id, title=definition.title, sampling_rate=sampling_rate)

    from matplotlib.ticker import FuncFormatter

    ordered = frame.sort("bin_start")
    bin_starts = ordered.get_column("bin_start").to_numpy()
    bin_ends = ordered.get_column("bin_end").to_numpy()
    values = ordered.get_column("value").to_numpy()
    if bin_starts.size == 0 or values.size == 0:
        return _render_empty_rate_plot_svg(dataset_id=dataset_id, title=definition.title, sampling_rate=sampling_rate)
    x_bounds = _numeric_values([*bin_starts.tolist(), *bin_ends.tolist()])

    figure = _create_svg_figure(width_inches=9.8, height_inches=6.2)
    figure.subplots_adjust(left=0.12, right=0.97, bottom=0.18, top=0.80)
    ax = figure.add_subplot(111)
    _configure_axes(ax)
    ax.set_xlabel(definition.x_label, fontsize=12)
    ax.set_ylabel(definition.y_label, fontsize=12)
    ax.set_xlim(float(x_bounds.min()), float(x_bounds.max()))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda value, _: _format_value(value)))

    y_scale_mode = _axis_scale_mode(values)
    if y_scale_mode == "log":
        y_min, y_max = _positive_log_bounds(values)
        ax.set_ylim(y_min, y_max)
    else:
        _, y_max = _value_bounds(values)
        ax.set_ylim(0.0, max(y_max, 1.0))
    _apply_log_based_axis(ax, axis="y", values=values)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: _format_count(value)))

    ax.bar(
        bin_starts,
        values,
        width=bin_ends - bin_starts,
        color=HISTOGRAM_STYLE["fill"],
        edgecolor=HISTOGRAM_STYLE["stroke"],
        linewidth=0.8,
        align="edge",
    )

    _configure_figure_text(
        figure=figure,
        title=f"{definition.title} | 1:{sampling_rate}",
        subtitle=_per_rate_subtitle(dataset_id=dataset_id, frame=ordered, sampling_rate=sampling_rate),
    )
    return _figure_to_svg(figure)


def _render_scatter_svg(
    *,
    dataset_id: str,
    definition: PlotQueryDefinition,
    frame,
    sampling_rate: int,
) -> str:
    if frame.is_empty():
        return _render_empty_rate_plot_svg(dataset_id=dataset_id, title=definition.title, sampling_rate=sampling_rate)

    from matplotlib.ticker import FuncFormatter

    valid_points = frame.select("x_value", "y_value").drop_nulls()
    if valid_points.is_empty():
        return _render_empty_rate_plot_svg(dataset_id=dataset_id, title=definition.title, sampling_rate=sampling_rate)
    x_values = valid_points.get_column("x_value").to_numpy()
    y_values = valid_points.get_column("y_value").to_numpy()
    point_count = valid_points.height

    figure = _create_svg_figure(width_inches=9.8, height_inches=6.2)
    figure.subplots_adjust(left=0.12, right=0.97, bottom=0.18, top=0.80)
    ax = figure.add_subplot(111)
    _configure_axes(ax)
    ax.set_xlabel(definition.x_label, fontsize=12)
    ax.set_ylabel(definition.y_label, fontsize=12)
    ax.scatter(
        x_values,
        y_values,
        **_scatter_render_kwargs(point_count),
    )

    x_min, x_max = _value_bounds(x_values)
    ax.set_xlim(x_min, x_max)
    _set_axis_bounds(ax, axis="y", values=y_values)
    _apply_log_based_axis(ax, axis="y", values=y_values)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda value, _: _format_value(value)))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: _format_value(value)))

    _configure_figure_text(
        figure=figure,
        title=f"{definition.title} | 1:{sampling_rate}",
        subtitle=_per_rate_subtitle(dataset_id=dataset_id, frame=frame, sampling_rate=sampling_rate),
    )
    return _figure_to_svg(figure)


def _set_axis_bounds(ax, *, axis: str, values: list[float]) -> None:
    scale_mode = _axis_scale_mode(values)
    if scale_mode == "log":
        lower_bound, upper_bound = _positive_log_bounds(values)
    else:
        lower_bound, upper_bound = _value_bounds(values)

    if axis == "x":
        ax.set_xlim(lower_bound, upper_bound)
        return
    if axis == "y":
        ax.set_ylim(lower_bound, upper_bound)
        return
    raise ValueError(f"Unsupported axis selector: {axis}")


def _rate_line_positions(sampling_rates: list[int]) -> list[float]:
    return [float(index) for index, _ in enumerate(sampling_rates)]


def _rate_line_bounds(x_positions: list[float]) -> tuple[float, float]:
    if len(x_positions) <= 1:
        return (-0.5, 0.5)
    return (x_positions[0] - 0.35, x_positions[-1] + 0.35)


def _scatter_render_kwargs(point_count: int) -> dict[str, object]:
    if point_count >= SCATTER_RASTERIZED_POINT_COUNT:
        return {
            "s": 2.0,
            "alpha": 0.28,
            "color": SCATTER_STYLE["color"],
            "edgecolors": "none",
            "linewidths": 0.0,
            "rasterized": True,
        }
    if point_count >= SCATTER_DENSE_POINT_COUNT:
        return {
            "s": 6.0,
            "alpha": 0.40,
            "color": SCATTER_STYLE["color"],
            "edgecolors": "none",
            "linewidths": 0.0,
            "rasterized": False,
        }
    return {
        "s": 28,
        "alpha": 0.7,
        "color": SCATTER_STYLE["color"],
        "edgecolors": SCATTER_STYLE["edgecolor"],
        "linewidths": 0.6,
        "rasterized": False,
    }


def _cross_rate_subtitle(*, dataset_id: str, frame) -> str:
    if frame.is_empty():
        return f"Dataset {dataset_id}"

    sampling_rates = [int(value) for value in frame.get_column("sampling_rate").to_list()]
    baseline_flow_counts = [
        int(value)
        for value in frame.get_column("baseline_flow_count").drop_nulls().to_list()
    ]
    parts = [
        f"Dataset {dataset_id}",
        f"sampling rates {', '.join(f'1:{rate}' for rate in sampling_rates)}",
    ]
    if baseline_flow_counts:
        parts.append(f"baseline flows {max(baseline_flow_counts)}")
    return " | ".join(parts)


def _per_rate_subtitle(*, dataset_id: str, frame, sampling_rate: int) -> str:
    parts = [
        f"Dataset {dataset_id}",
        f"sampling rate 1:{sampling_rate}",
    ]
    if "defined_flow_count" in frame.columns and not frame.is_empty():
        parts.append(f"defined flows {int(frame.get_column('defined_flow_count').max() or 0)}")
    if "size_basis" in frame.columns and not frame.is_empty():
        basis_values = sorted(
            str(value)
            for value in frame.get_column("size_basis").drop_nulls().unique().to_list()
        )
        if basis_values:
            parts.append(f"size basis {basis_values[0]}")
    return " | ".join(parts)


def _replace_plots_directory_atomically(*, rendered_plots_dir: Path, plots_dir: Path) -> tuple[Path, ...]:
    backup_dir = plots_dir.parent / ".plots_replot_backup"
    shutil.rmtree(backup_dir, ignore_errors=True)

    had_existing_plots = plots_dir.exists()
    if had_existing_plots:
        plots_dir.rename(backup_dir)
    try:
        rendered_plots_dir.rename(plots_dir)
    except Exception:
        if had_existing_plots and backup_dir.exists():
            backup_dir.rename(plots_dir)
        raise
    finally:
        shutil.rmtree(backup_dir, ignore_errors=True)

    return tuple(sorted(path for path in plots_dir.rglob("*.svg") if path.is_file()))


def _merge_rendered_plots(*, rendered_plots_dir: Path, plots_dir: Path) -> tuple[Path, ...]:
    plots_dir.mkdir(parents=True, exist_ok=True)
    promoted_paths: list[Path] = []
    for source_path in sorted(path for path in rendered_plots_dir.rglob("*.svg") if path.is_file()):
        relative_path = source_path.relative_to(rendered_plots_dir)
        destination_path = plots_dir / relative_path
        destination_path.parent.mkdir(parents=True, exist_ok=True)
        source_path.replace(destination_path)
        promoted_paths.append(destination_path)
    return tuple(promoted_paths)


def _render_empty_plot_svg(*, dataset_id: str, title: str) -> str:
    figure = _create_svg_figure(width_inches=9.8, height_inches=6.2)
    _configure_figure_text(
        figure=figure,
        title=title,
        subtitle=f"Dataset {dataset_id} | no defined values were available for this plot.",
    )
    return _figure_to_svg(figure)


def _render_empty_rate_plot_svg(*, dataset_id: str, title: str, sampling_rate: int) -> str:
    figure = _create_svg_figure(width_inches=9.8, height_inches=6.2)
    _configure_figure_text(
        figure=figure,
        title=f"{title} | 1:{sampling_rate}",
        subtitle=f"Dataset {dataset_id} | no defined values were available for this plot.",
    )
    return _figure_to_svg(figure)


def _value_bounds(values: list[float]) -> tuple[float, float]:
    numeric_values = _numeric_values(values)
    minimum = float(numeric_values.min())
    maximum = float(numeric_values.max())
    if minimum == maximum:
        padding = max(abs(maximum) * 0.1, 0.1)
        return minimum - padding, maximum + padding

    padding = max((maximum - minimum) * 0.12, abs(maximum) * 0.05, 0.05)
    adjusted_minimum = minimum - padding
    if minimum >= 0:
        adjusted_minimum = max(0.0, adjusted_minimum)
    return adjusted_minimum, maximum + padding


def _positive_log_bounds(values: list[float]) -> tuple[float, float]:
    numeric_values = _numeric_values(values)
    import numpy as np

    positive_values = numeric_values[numeric_values > 1e-12]
    if positive_values.size == 0:
        raise ValueError("Positive log bounds require strictly positive values.")

    minimum = float(positive_values.min())
    maximum = float(positive_values.max())
    if minimum == maximum:
        padding_exponent = 0.12
    else:
        span_exponent = log10(maximum) - log10(minimum)
        padding_exponent = max(span_exponent * 0.08, 0.08)
    lower_bound = 10 ** (log10(minimum) - padding_exponent)
    upper_bound = 10 ** (log10(maximum) + padding_exponent)
    return lower_bound, upper_bound


def _numeric_values(values):
    import numpy as np

    numeric_values = np.asarray(values, dtype=float).reshape(-1)
    if numeric_values.size == 0:
        return numeric_values
    return numeric_values[np.isfinite(numeric_values)]


def _format_count(value: float) -> str:
    rounded = round(value)
    if abs(value - rounded) < 1e-9:
        return str(int(rounded))
    return _format_value(value)


def _format_value(value: float) -> str:
    if abs(value) < 1e-12:
        return "0"

    magnitude = abs(value)
    if magnitude >= 1_000:
        return f"{value:.0f}"
    if magnitude >= 100:
        return f"{value:.1f}"
    if magnitude >= 10:
        return f"{value:.2f}".rstrip("0").rstrip(".")
    if magnitude >= 1:
        return f"{value:.2f}".rstrip("0").rstrip(".")
    if magnitude >= 0.01:
        return f"{value:.4f}".rstrip("0").rstrip(".")
    if magnitude >= 0.0001:
        return f"{value:.6f}".rstrip("0").rstrip(".")
    return f"{value:.2e}"


__all__ = [
    "describe_module",
    "discover_result_datasets",
    "discover_saved_plot_datasets",
    "render_plots_from_query_dir",
    "replot_saved_results",
    "run_module",
]
