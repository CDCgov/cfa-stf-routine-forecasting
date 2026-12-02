"""Credible intervals and headless forecast figures from tidy draws."""

from pathlib import Path

import polars as pl
from cfa.stf.forecasttools import read_tabular, write_tabular
from mizani.labels import label_number, label_percent
from plotnine import (
    aes,
    geom_point,
    geom_ribbon,
    geom_step,
    ggplot,
    labs,
    scale_color_manual,
    scale_fill_manual,
    scale_x_date,
    scale_y_continuous,
    theme,
    theme_minimal,
)

CI_WIDTHS = (0.5, 0.8, 0.95)
SERIES_COLUMNS = ["geo_value", "disease", "resolution", ".variable"]
DISEASE_LABELS = {"covid": "COVID-19", "flu": "Flu", "rsv": "RSV"}


def summarize_intervals(samples: pl.DataFrame) -> pl.DataFrame:
    """Median and central intervals using R type-7 sample quantiles.

    As in ggdist::median_qi, missing draws propagate to the summary rather
    than being silently excluded. All columns except draw indices and the
    value identify a group.
    """
    keys = [
        c
        for c in samples.columns
        if c not in (".chain", ".iteration", ".draw", ".value")
    ]
    values = pl.col(".value").cast(pl.Float64).fill_nan(None)
    return pl.concat(
        samples.group_by(keys)
        .agg(
            pl.when(values.is_null().any()).then(None).otherwise(stat).alias(name)
            for name, stat in (
                (".value", values.median()),
                (".lower", values.quantile((1 - width) / 2, interpolation="linear")),
                (".upper", values.quantile((1 + width) / 2, interpolation="linear")),
            )
        )
        .with_columns(
            pl.lit(width).alias(".width"),
            pl.lit("median").alias(".point"),
            pl.lit("qi").alias(".interval"),
        )
        for width in CI_WIDTHS
    )


def get_ci(
    model_fit_dir: Path,
    save: bool = False,
    *,
    samples: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Reuse saved intervals, or summarize samples when no interval file exists."""
    directory = Path(model_fit_dir)
    path = directory / "ci.parquet"
    if path.is_file():
        ci = read_tabular(path)
    else:
        if samples is None:
            samples = read_tabular(directory / "samples.parquet")
        ci = summarize_intervals(samples)
    if save:
        write_tabular(ci, path)
    return ci


def make_forecast_figure(
    ci: pl.DataFrame, dat: pl.DataFrame, y_transform: str = "identity"
) -> ggplot:
    """Build a plotnine plot for one location/disease/resolution/variable series."""
    if y_transform not in ("identity", "log10"):
        raise ValueError("y_transform must be 'identity' or 'log10'")
    location, disease, _, variable = ci.select(SERIES_COLUMNS).unique().row(0)
    proportion = variable.startswith("prop")
    core = (
        "Emergency Department Visits"
        if "ed_visits" in variable
        else "Hospital Admissions"
        if "hospital" in variable
        else ""
    )
    prefix = "Other" if variable.startswith("other") else DISEASE_LABELS[disease]
    if y_transform == "log10":
        ci = ci.with_columns(
            pl.when(pl.col(c) > 0).then(pl.col(c)).otherwise(None).alias(c)
            for c in (".value", ".lower", ".upper")
        )
        dat = dat.with_columns(
            pl.when(pl.col(".value") > 0)
            .then(pl.col(".value"))
            .otherwise(None)
            .alias(".value")
        )

    plot = ggplot()
    for width in reversed(CI_WIDTHS):
        band = ci.filter(pl.col(".width") == width).sort("date")
        # Expand each interval to its neighboring date midpoints so ribbons
        # retain centered steps, including half days for irregular date gaps.
        band = band.with_columns(pl.col("date").cast(pl.Datetime("us")))
        date = pl.col("date")
        band = band.with_columns(
            pl.concat_list(
                (date - date.diff() / 2).fill_null(date),
                (date + (date.shift(-1) - date) / 2).fill_null(date),
            ).alias("date"),
            pl.lit(f"{width:.0%}").alias("interval_width"),
        ).explode("date")
        plot += geom_ribbon(
            band,
            aes(x="date", ymin=".lower", ymax=".upper", fill="interval_width"),
            color="none",
            na_rm=True,
        )
    median = ci.filter(pl.col(".width") == CI_WIDTHS[0]).sort("date")
    plot += geom_step(
        median,
        aes(x="date", y=".value"),
        direction="mid",
        color="#08519c",
        na_rm=True,
    )
    return (
        plot
        + geom_point(dat, aes(x="date", y=".value", color="data_type"), na_rm=True)
        + scale_x_date(name="Date")
        + scale_y_continuous(
            name=f"Proportion of {core}" if proportion else core,
            trans=y_transform,
            labels=label_percent() if proportion else label_number(big_mark=","),
        )
        + scale_fill_manual(
            name="Credible Interval Width",
            values={"95%": "#deebf7", "80%": "#9ecae1", "50%": "#3182bd"},
            breaks=["50%", "80%", "95%"],
        )
        + scale_color_manual(
            name="Data Type",
            values={"eval": "#c0ff3e", "train": "deeppink"},
            breaks=["train", "eval"],
            labels=["Train", "Eval"],
        )
        + labs(title=f"{prefix} {core} in {location}")
        + theme_minimal()
        + theme(figure_size=(9.7, 6), legend_position="bottom")
    )


def write_forecast_figures(model_fit_dir: Path, ci: pl.DataFrame) -> None:
    """Save both scales of every forecast series with standard PDF filenames."""
    directory = Path(model_fit_dir)
    dat = read_tabular(directory / "data" / "combined_data.tsv")
    fig_dir = directory / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    for key, series_ci in ci.partition_by(SERIES_COLUMNS, as_dict=True).items():
        series_dat = dat.filter(
            pl.all_horizontal(
                pl.col(c) == value for c, value in zip(SERIES_COLUMNS, key)
            )
        )
        for transform in ("identity", "log10"):
            plot = make_forecast_figure(series_ci, series_dat, transform)
            plot.save(
                filename=fig_dir / f"{directory.name}_{key[-1]}_{transform}.pdf",
                verbose=False,
            )


def make_figures_from_model_fit_dir(
    model_fit_dir: Path, save_ci: bool = False, save_figs: bool = True
) -> None:
    """Generate forecast intervals and optionally save them and PDF figures."""
    directory = Path(model_fit_dir)
    ci = get_ci(directory, save=save_ci)
    if save_figs:
        write_forecast_figures(directory, ci)
