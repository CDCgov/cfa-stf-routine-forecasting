"""Build the JSON vintage `resume_forecast.jl` reads from one forecast run."""

import datetime as dt
import json
import logging
from pathlib import Path

import polars as pl

from cfa.stf.routine.data.reporting_delay import reporting_fractions
from cfa.stf.routine.forecast_run import ForecastRun

COUNT_VARIABLE = "observed_ed_visits"


def _extract_daily_counts(
    forecast_run: ForecastRun,
) -> tuple[list[dt.date], list[float]]:
    """Select the run's reported daily ED visit counts, oldest first."""
    source = forecast_run.nssp
    if source is None:
        raise ValueError("The forecast run does not contain NSSP data")
    if source.resolution != "daily":
        raise ValueError(
            f"The mechanistic NSSP model needs daily data, got {source.resolution!r}"
        )
    data = (
        source.data.filter(
            (pl.col(".variable") == COUNT_VARIABLE)
            & pl.col(".value").is_not_null()
            & pl.col(".value").cast(pl.Float64).is_finite()
        )
        .select("date", pl.col(".value").cast(pl.Float64).alias("value"))
        .sort("date")
    )
    return data.get_column("date").to_list(), data.get_column("value").to_list()


def convert_to_mech_nssp_daily_json(
    *,
    forecast_run: ForecastRun,
    reporting_delay_pmf: list[float],
    logger: logging.Logger | None = None,
) -> Path:
    """
    Serialize one forecast run as the vintage the model resumes on.

    Each reported day carries its count as reported and the expected fraction of
    its final count already reported. The JSON can omit every count after the
    saved filter state. Fractions are anchored on the NSSP vintage date, which
    equals the forecast date when the feed is current.
    """
    logger = logger or logging.getLogger(__name__)
    dates, reports = _extract_daily_counts(forecast_run)
    fractions = reporting_fractions(
        dates,
        as_of=forecast_run.nssp.freshness.selected_version_date,
        pmf=reporting_delay_pmf,
    )
    model_input = {
        "dates": [date.isoformat() for date in dates],
        "observations": [round(report) for report in reports],
        "reporting_fractions": fractions,
        "forecast_date": forecast_run.forecast_date.isoformat(),
        "forecast_through": forecast_run.forecast_through.isoformat(),
    }

    input_path = forecast_run.model_dir / f"{forecast_run.model_name}_input.json"
    input_path.parent.mkdir(parents=True, exist_ok=True)
    with input_path.open("w") as file:
        json.dump(model_input, file, indent=2)
    logger.info(
        "Saved mechanistic NSSP input JSON to %s with %s reported days, %s provisional",
        input_path,
        len(dates),
        sum(fraction < 1.0 for fraction in fractions),
    )
    return input_path
