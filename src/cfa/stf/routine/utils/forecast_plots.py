"""Credible intervals and headless forecast figures from tidy draws."""

from pathlib import Path

import polarbayes as pb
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
    scale_fill_brewer,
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
    return pb.summarize_frame(
        samples,
        value=".value",
        by=keys,
        point="median",
        interval="qi",
        prob=CI_WIDTHS,
        skipna=False,
    ).select(
        *keys,
        pl.col("estimate").alias(".value"),
        pl.col("lower", "upper").name.prefix("."),
        pl.col("prob").alias(".width"),
        pl.col("point", "interval").name.prefix("."),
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
    ci_rows = ci.lazy()
    observations = dat.lazy()
    location, disease, _, variable = (
        ci_rows.select(SERIES_COLUMNS).unique().collect().row(0)
    )
    proportion = variable.startswith("prop")
    core = (
        "Emergency Department Visits"
        if "ed_visits" in variable
        else "Hospital Admissions"
        if "hospital" in variable
        else ""
    )
    prefix = "Other" if variable.startswith("other") else DISEASE_LABELS[disease]
    y_limits = None
    subtitle = None
    if y_transform == "log10":
        ci_rows = ci_rows.with_columns(
            pl.when(
                pl.col(".value", ".upper").is_finite()
                & (pl.col(".value", ".upper") > 0)
            )
            .then(pl.col(".value", ".upper"))
            .otherwise(None),
            # log10(0) is -inf, which plotnine clips at the panel edge.
            pl.when(pl.col(".lower").is_finite() & (pl.col(".lower") >= 0))
            .then(pl.col(".lower"))
            .otherwise(None),
        )
        observations = observations.with_columns(
            pl.when(pl.col(".value").is_finite() & (pl.col(".value") > 0))
            .then(pl.col(".value"))
            .otherwise(None)
            .alias(".value")
        )
        positive_ci = ci_rows.select(
            pl.any_horizontal(pl.col(".value", ".lower", ".upper") > 0).any()
        )
        positive_data = observations.select((pl.col(".value") > 0).any())
        if not any(
            result.item() for result in pl.collect_all([positive_ci, positive_data])
        ):
            y_limits = (1, 10)
            subtitle = "No positive values to display on a log10 scale."

    plot = ggplot()
    date = pl.col("date")
    for width in reversed(CI_WIDTHS):
        # Expand each interval to its neighboring date midpoints so ribbons
        # retain centered steps, including half days for irregular date gaps.
        band = (
            ci_rows.filter(pl.col(".width") == width)
            .sort("date")
            .with_columns(date.cast(pl.Datetime("us")))
            .with_columns(
                date=pl.concat_list(
                    (date - date.diff() / 2).fill_null(date),
                    (date + (date.shift(-1) - date) / 2).fill_null(date),
                ),
                interval_width=pl.lit(f"{width:.0%}"),
            )
            .explode("date", empty_as_null=False)
            .collect()
        )
        plot += geom_ribbon(
            band,
            aes(x="date", ymin=".lower", ymax=".upper", fill="interval_width"),
            color="none",
            na_rm=True,
        )
    median = ci_rows.filter(pl.col(".width") == CI_WIDTHS[0]).sort("date").collect()
    median_count = median.height - median[".value"].null_count()
    if median_count >= 2:
        plot += geom_step(
            median,
            aes(x="date", y=".value"),
            direction="mid",
            color="#08519c",
            na_rm=True,
        )
    elif median_count == 1:
        plot += geom_point(
            median, aes(x="date", y=".value"), color="#08519c", na_rm=True
        )
    return (
        plot
        + geom_point(
            observations.collect(),
            aes(x="date", y=".value"),
            color="deeppink",
            na_rm=True,
        )
        + scale_x_date(name="Date")
        + scale_y_continuous(
            name=f"Proportion of {core}" if proportion else core,
            trans=y_transform,
            labels=label_percent() if proportion else label_number(big_mark=","),
            limits=y_limits,
        )
        + scale_fill_brewer(
            name="Credible Interval Width",
            limits=[f"{width:.0%}" for width in reversed(CI_WIDTHS)],
            breaks=[f"{width:.0%}" for width in CI_WIDTHS],
        )
        + labs(title=f"{prefix} {core} in {location}", subtitle=subtitle)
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
