"""Python publication of model and fusion forecast artifacts."""

import datetime as dt
from pathlib import Path
from typing import Literal

import polars as pl
from cfa.stf.forecasttools import read_tabular, write_tabular

from cfa.stf.routine.utils.forecast_plots import (
    get_ci,
    write_forecast_figures,
)

HUB_COLUMNS = [
    "model_id",
    "output_type",
    "output_type_id",
    "value",
    "reference_date",
    "target",
    "horizon",
    "target_end_date",
    "location",
    "horizon_timescale",
    "resolution",
    "disease",
]
HUB_QUANTILES = (0.01, 0.025, *(i / 20 for i in range(1, 20)), 0.975, 0.99)
OutputType = Literal["samples", "quantiles", "both"]


def samples_to_hubverse(
    samples: pl.DataFrame,
    model_id: str,
    forecast_date: dt.date,
    output_type: OutputType = "samples",
) -> pl.DataFrame:
    """Convert tidy draws to Hubverse output, retaining historical dates.

    Quantiles use linear interpolation (R's type 7). Sample identifiers are
    Int32; quantile and combined output identifiers are Float64.
    """
    if output_type not in ("samples", "quantiles", "both"):
        raise ValueError("output_type must be 'samples', 'quantiles', or 'both'")
    disease = pl.col("disease")
    variable = pl.col(".variable")
    target = (
        pl.when(variable == "observed_hospital_admissions")
        .then(pl.concat_str(pl.lit("inc "), disease, pl.lit(" hosp")))
        .when(variable == "observed_ed_visits")
        .then(pl.concat_str(pl.lit("inc "), disease, pl.lit(" ed visits")))
        .when(variable == "other_ed_visits")
        .then(pl.lit("inc other ed visits"))
        .when(variable == "prop_disease_ed_visits")
        .then(pl.concat_str(pl.lit("inc "), disease, pl.lit(" prop ed visits")))
        .otherwise(variable)
    )
    hub = samples.select(
        pl.lit(model_id).alias("model_id"),
        pl.lit("sample").alias("output_type"),
        pl.col(".draw").cast(pl.Int32).alias("output_type_id"),
        pl.col(".value").cast(pl.Float64).alias("value"),
        pl.lit(forecast_date).alias("reference_date"),
        pl.concat_str(
            pl.when(pl.col("resolution") == "epiweekly")
            .then(pl.lit("wk "))
            .otherwise(pl.lit("")),
            target,
        ).alias("target"),
        (pl.col("date") - forecast_date)
        .dt.total_days()
        .cast(pl.Float64)
        .alias("horizon"),
        pl.col("date").alias("target_end_date"),
        pl.col("geo_value").alias("location"),
        pl.lit("days").alias("horizon_timescale"),
        "resolution",
        "disease",
    )
    if output_type == "samples":
        return hub
    # hubUtils rejects missing values when converting samples to quantiles.
    if hub["value"].null_count() or hub["value"].is_nan().any():
        raise ValueError("Cannot compute Hubverse quantiles with missing values")
    keys = [
        c for c in HUB_COLUMNS if c not in ("output_type", "output_type_id", "value")
    ]
    quantiles = (
        hub.group_by(keys)
        .agg(
            pl.col("value").quantile(p, interpolation="linear").alias(str(p))
            for p in HUB_QUANTILES
        )
        .unpivot(index=keys, variable_name="output_type_id", value_name="value")
        .with_columns(
            pl.lit("quantile").alias("output_type"),
            pl.col("output_type_id").cast(pl.Float64),
        )
        .select(*keys, "output_type", "output_type_id", "value")
    )
    if output_type == "quantiles":
        return quantiles
    return pl.concat(
        [
            quantiles,
            hub.with_columns(pl.col("output_type_id").cast(pl.Float64)).select(
                quantiles.columns
            ),
        ]
    )


def model_fit_dir_to_hub_tbl(
    model_fit_dir: Path | str,
    forecast_date: dt.date,
    output_type: OutputType = "samples",
) -> None:
    """Write hubverse_table.parquet from a model fit's tidy draws."""
    directory = Path(model_fit_dir)
    hub = samples_to_hubverse(
        read_tabular(directory / "samples.parquet"),
        directory.name,
        forecast_date,
        output_type,
    )
    write_tabular(hub, directory / "hubverse_table.parquet")


def postprocess_model_fit_dir(model_fit_dir: Path, forecast_date: dt.date) -> None:
    """Save intervals, figures, and Hubverse samples from one sample-file read."""
    directory = Path(model_fit_dir)
    samples = read_tabular(directory / "samples.parquet")
    ci = get_ci(directory, save=True, samples=samples)
    write_forecast_figures(directory, ci)
    write_tabular(
        samples_to_hubverse(samples, directory.name, forecast_date),
        directory / "hubverse_table.parquet",
    )
