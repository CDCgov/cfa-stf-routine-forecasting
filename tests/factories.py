import datetime as dt
import json
from collections.abc import Collection
from pathlib import Path

import polars as pl

from cfa.stf.routine.data.data_access import (
    DataFreshness,
    ForecastSourceName,
    NHSNData,
    NSSPData,
    SurveillanceInputs,
)
from cfa.stf.routine.forecast_run import ForecastRun
from cfa.stf.routine.forecast_window import ForecastWindow

DEFAULT_FORECAST_DATE = dt.date(2024, 12, 20)


def make_test_surveillance_inputs(
    *,
    loc_abb: str = "CA",
    forecast_date: dt.date = DEFAULT_FORECAST_DATE,
    first_training_date: dt.date | None = None,
    last_training_date: dt.date | None = None,
    loc_pop: int = 1,
    nhsn_prelim: bool = False,
    sources: Collection[ForecastSourceName] = ("nssp", "nhsn"),
) -> SurveillanceInputs:
    last_training_date = last_training_date or forecast_date
    first_training_date = first_training_date or last_training_date
    training_dates = list(dict.fromkeys((first_training_date, last_training_date)))
    requested_sources = frozenset(sources)

    nssp_data = pl.DataFrame(
        {
            "date": [date for date in training_dates for _ in range(2)],
            "state_abb": [loc_abb] * (2 * len(training_dates)),
            ".variable": ["observed_ed_visits", "other_ed_visits"]
            * len(training_dates),
            ".value": [10, 90] * len(training_dates),
            "data_type": ["train"] * (2 * len(training_dates)),
            "resolution": ["daily"] * (2 * len(training_dates)),
        }
    )
    nhsn_data = pl.DataFrame(
        {
            "date": training_dates,
            "state_abb": [loc_abb] * len(training_dates),
            "value": [5] * len(training_dates),
            "data_type": ["train"] * len(training_dates),
            "resolution": ["epiweekly"] * len(training_dates),
        }
    )

    def freshness(source: str) -> DataFreshness:
        return DataFreshness(
            source=source,
            selected_version_date=forecast_date,
            forecast_date=forecast_date,
            is_stale=False,
            reason=f"Test {source.upper()} data",
        )

    nssp = (
        NSSPData(
            data=nssp_data,
            freshness=freshness("nssp"),
            resolution="daily",
        )
        if "nssp" in requested_sources
        else None
    )
    nhsn = (
        NHSNData(
            data=nhsn_data,
            freshness=freshness("nhsn"),
            prelim=nhsn_prelim,
        )
        if "nhsn" in requested_sources
        else None
    )
    return SurveillanceInputs(
        loc_pop=loc_pop,
        nssp=nssp,
        nhsn=nhsn,
    )


def make_test_forecast_run(
    *,
    output_dir: Path | str,
    disease: str = "covid",
    loc: str = "CA",
    forecast_date: dt.date = DEFAULT_FORECAST_DATE,
    n_lookback_days: int | None = 90,
    min_allowed_training_date: dt.date | None = None,
    first_training_date: dt.date | None = None,
    max_allowed_training_date: dt.date | None = None,
    last_training_date: dt.date | None = None,
    exclude_last_n_days: int = 0,
    model_name: str = "test_model",
    loc_pop: int = 1,
    nhsn_prelim: bool = False,
    sources: Collection[ForecastSourceName] = ("nssp", "nhsn"),
) -> ForecastRun:
    """Build internally consistent state for one test forecast run."""
    expected_max_allowed_training_date = forecast_date - dt.timedelta(
        days=exclude_last_n_days + 1
    )
    if max_allowed_training_date is None:
        max_allowed_training_date = expected_max_allowed_training_date
    elif max_allowed_training_date != expected_max_allowed_training_date:
        raise ValueError(
            "max_allowed_training_date must agree with forecast_date and "
            "exclude_last_n_days"
        )

    forecast_window = ForecastWindow(
        forecast_date=forecast_date,
        n_lookback_days=n_lookback_days,
        exclude_last_n_days=exclude_last_n_days,
    )
    expected_min_allowed_training_date = forecast_window.min_allowed_training_date
    if (
        min_allowed_training_date is not None
        and min_allowed_training_date != expected_min_allowed_training_date
    ):
        raise ValueError(
            "min_allowed_training_date must agree with forecast_date and n_lookback_days"
        )
    min_allowed_training_date = expected_min_allowed_training_date
    first_training_date = (
        first_training_date or min_allowed_training_date or max_allowed_training_date
    )
    last_training_date = last_training_date or max_allowed_training_date
    if (
        min_allowed_training_date is not None
        and first_training_date < min_allowed_training_date
    ) or not first_training_date <= last_training_date <= max_allowed_training_date:
        raise ValueError("observed training dates must fall within the allowed window")

    surveillance = make_test_surveillance_inputs(
        loc_abb=loc,
        forecast_date=forecast_date,
        first_training_date=first_training_date,
        last_training_date=last_training_date,
        loc_pop=loc_pop,
        nhsn_prelim=nhsn_prelim,
        sources=sources,
    )
    return ForecastRun(
        disease=disease,
        loc=loc,
        forecast_window=forecast_window,
        model_name=model_name,
        output_dir=Path(output_dir),
        surveillance=surveillance,
        requested_window=forecast_window,
    )


def write_test_mech_state(
    state_root: Path,
    *,
    loc: str = "CA",
    disease: str = "covid",
    result_set: str = "test-set",
    state_date: dt.date = dt.date(2024, 12, 10),
    start_date: dt.date = dt.date(2024, 5, 4),
    n_ahead: int = 42,
    report_date: dt.date | None = None,
    pointer: bool = True,
    prefix: str = "mech-states",
) -> Path:
    """Lay out a saved mechanistic NSSP state as `publish_state` does.

    Only the manifest metadata the pipeline reads is written; the parquet tables
    are empty placeholders, so the state can be resolved but not resumed.
    """
    relative = (
        Path(prefix)
        / "mech_nssp_daily"
        / disease
        / result_set
        / "states"
        / state_date.isoformat()
        / loc
    )
    state_dir = state_root / relative
    state_dir.mkdir(parents=True)
    tables = ["particle_weights.parquet", "particles.parquet"]
    for name in tables:
        (state_dir / name).touch()
    (state_dir / "manifest.toml").write_text(
        f"""
kind = "split_mixture"
schema_version = 1

[metadata]
data_report_date = {(report_date or state_date + dt.timedelta(days=2)).isoformat()}
state_date = {state_date.isoformat()}

[metadata.inputs]
disease = "{disease}"
location = "{loc.lower()}"
n_ahead = {n_ahead}
start_date = {start_date.isoformat()}

[metadata.provenance]
julia_version = "1.13.4"
"""
    )
    if pointer:
        pointer_path = state_dir.parents[2] / "latest" / f"{loc}.json"
        pointer_path.parent.mkdir(exist_ok=True)
        pointer_path.write_text(
            json.dumps(
                {
                    "path": relative.as_posix(),
                    "state_date": state_date.isoformat(),
                    "location": loc,
                    "files": [*tables, "manifest.toml"],
                    "published_at": "2024-12-11T00:00:00+00:00",
                }
            )
        )
    return state_dir
