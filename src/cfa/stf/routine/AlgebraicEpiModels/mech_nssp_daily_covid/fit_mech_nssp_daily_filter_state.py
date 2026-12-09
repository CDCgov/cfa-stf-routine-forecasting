"""Fit a saved filter state for the mechanistic daily NSSP model ("pre-baking").

Fitting the model from the start of its history is the expensive half of the
work. It runs here, on the same NSSP feed the weekly forecast reads, and leaves
a filter state the forecast pipeline resumes from.
"""

import datetime as dt
import logging
import math
import tempfile
import tomllib
from pathlib import Path

import polars as pl
from cfa.stf.data import get_nnh_right_truncation_pmf

from cfa.stf.routine._paths import MECH_NSSP_DAILY_DIR
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid.filter_state import (
    SavedFilterState,
    latest_fitted_version_date,
    publish_filter_state,
)
from cfa.stf.routine.data.data_access import load_surveillance_inputs
from cfa.stf.routine.data.reporting_delay import reporting_fractions
from cfa.stf.routine.forecast_window import EARLIEST_TRAINING_DATE
from cfa.stf.routine.utils.language_utils import run_julia_script

_FIT_SCRIPT = MECH_NSSP_DAILY_DIR / "fit_filter_state.jl"
FILTER_STATE_CONFIG = MECH_NSSP_DAILY_DIR / "config.toml"
CLIMATOLOGY = MECH_NSSP_DAILY_DIR / "indoor_activity_climatology.csv"
COUNT_TARGET = "ed_visit_count"

# The model's weekday effect is estimated once, from the counts before the
# earliest vintage it is given. This is the first NSSP version the model was developed on.
WEEKDAY_EFFECT_ORIGIN = dt.date(2024, 2, 21)


def build_vintaged_counts(
    counts: pl.DataFrame,
    *,
    loc: str,
    version_date: dt.date,
    origins: list[dt.date],
    reporting_delay_pmf: list[float],
) -> pl.DataFrame:
    """
    Build the vintaged counts `fit_filter_state.jl` reads for one location.

    `counts` holds the latest NSSP version's ``date`` and ``value``. The result
    is those counts under several vintage dates, not a reporting triangle of what
    was known when. The version's own vintage is the whole version, with each day's
    reporting fraction, and supplies the days the filter state assimilates. Each origin
    vintage is the same counts for the days before the origin, as fully reported,
    and is what the model initialises itself from: a fit made now should start
    from the best counts there are.
    """
    counts = counts.sort("date")
    dates = counts.get_column("date").to_list()
    vintages = [
        counts.select(
            "date",
            as_of=pl.lit(version_date),
            reporting_fraction=pl.Series(
                reporting_fractions(dates, as_of=version_date, pmf=reporting_delay_pmf)
            ),
        )
    ]
    for origin in sorted(set(origins)):
        if origin >= version_date:
            raise ValueError(
                f"The model is initialised from the days before {origin}, which is "
                f"not before the NSSP version date {version_date}."
            )
        history = counts.filter(pl.col("date") < origin)
        if history.is_empty():
            raise ValueError(
                f"The NSSP counts for {loc} hold no day before {origin}, which the "
                "model is initialised from."
            )
        vintages.append(
            history.select("date", as_of=pl.lit(origin), reporting_fraction=pl.lit(1.0))
        )
    return (
        pl.concat(vintages)
        .join(counts, on="date")
        .select(
            "date",
            "as_of",
            location=pl.lit(loc),
            target=pl.lit(COUNT_TARGET),
            observation=pl.col("value").round().cast(pl.Int64),
            reporting_fraction="reporting_fraction",
        )
        .sort("as_of", "date")
    )


def run_mech_nssp_daily_filter_state_fit(
    counts_path: Path,
    filter_state_dir: Path,
    *,
    loc: str,
    population: float,
    version_date: dt.date,
    config_path: Path = FILTER_STATE_CONFIG,
    revision_margin_days: int = 0,
    n_threads: int | str = 4,
    timeout_seconds: float | None = 10800,
) -> None:
    """Fit the model to the settled days of one NSSP version and write its filter state."""
    run_julia_script(
        _FIT_SCRIPT,
        [
            # The script calls its input a triangle: it also takes true as-of vintages.
            f"--triangle={counts_path}",
            f"--location={loc}",
            f"--population={population}",
            f"--filter-state-dir={filter_state_dir}",
            f"--config={config_path}",
            f"--version-date={version_date.isoformat()}",
            f"--climatology={CLIMATOLOGY}",
            f"--revision-margin-days={revision_margin_days}",
        ],
        executor_flags=[
            f"--project={MECH_NSSP_DAILY_DIR}",
            f"--threads={n_threads}",
        ],
        function_name="run_mech_nssp_daily_filter_state_fit",
        capture_output=True,
        timeout=timeout_seconds,
    )


def main(
    disease: str,
    loc: str,
    version_date: dt.date,
    filter_state_root: Path | str,
    result_set: str,
    revision_margin_days: int = 0,
    n_threads: int | str = 4,
    timeout_seconds: float | None = 10800,
    fail_on_stale_data: bool = False,
    config_path: Path | str = FILTER_STATE_CONFIG,
    weekday_effect_origin: dt.date | None = WEEKDAY_EFFECT_ORIGIN,
    logger: logging.Logger | None = None,
) -> SavedFilterState | None:
    """
    Fit and publish one location's saved filter state from the latest NSSP version.

    `version_date` is the NSSP version to fit to. If the latest version is older,
    it is stale: the fit then uses the version's own date, or stops when
    `fail_on_stale_data` is set. Returns the published filter state, or None when a
    filter state fitted to this version or a later one is already published.
    """
    if logger is None:
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)
    if timeout_seconds is not None and (
        not math.isfinite(timeout_seconds) or timeout_seconds <= 0
    ):
        raise ValueError("timeout_seconds must be finite and positive, or None")
    if revision_margin_days < 0:
        raise ValueError("revision_margin_days must be nonnegative")
    with Path(config_path).open("rb") as file:
        config = tomllib.load(file)
    if config["disease"] != disease:
        raise ValueError(
            f"{config_path} configures the model for {config['disease']}, "
            f"not {disease}."
        )

    surveillance = load_surveillance_inputs(
        disease=disease,
        loc_abb=loc,
        forecast_date=version_date,
        min_allowed_training_date=EARLIEST_TRAINING_DATE,
        max_allowed_training_date=version_date - dt.timedelta(days=1),
        sources={"nssp"},
        fail_on_stale_data=fail_on_stale_data,
        logger=logger,
    )
    # The days the filter state assimilates end with the version that was loaded,
    # whatever version the fit was asked for.
    loaded_version = surveillance.nssp.freshness.selected_version_date
    store = {
        "loc": loc,
        "disease": disease,
        "result_set": result_set,
    }
    fitted_through = latest_fitted_version_date(filter_state_root, **store)
    if fitted_through is not None and fitted_through >= loaded_version:
        logger.info(
            "A filter state for %s fitted to the %s NSSP version is already published; "
            "nothing to do for the %s version.",
            loc,
            fitted_through,
            loaded_version,
        )
        return None

    origins = [dt.date.fromisoformat(config["initialisation_origin"])]
    if weekday_effect_origin is not None:
        origins.append(weekday_effect_origin)
    vintaged_counts = build_vintaged_counts(
        surveillance.nssp.data.filter(
            (pl.col(".variable") == "observed_ed_visits")
            & (pl.col("date") < loaded_version)
            & pl.col(".value").is_not_null()
        ).select("date", pl.col(".value").cast(pl.Float64).alias("value")),
        loc=loc,
        version_date=loaded_version,
        origins=origins,
        reporting_delay_pmf=get_nnh_right_truncation_pmf(
            state_abb=loc,
            disease=disease,
            as_of=loaded_version,
            reference_date=loaded_version,
        ),
    )
    with tempfile.TemporaryDirectory(prefix=f"mech_filter_state_{loc}_") as work_dir:
        counts_path = Path(work_dir) / "vintaged_counts.csv"
        vintaged_counts.write_csv(counts_path)
        time_limit = (
            "no time limit"
            if timeout_seconds is None
            else f"a {timeout_seconds}-second time limit"
        )
        logger.info(
            "Fitting the %s filter state for %s to the %s NSSP version with %s...",
            disease,
            loc,
            loaded_version,
            time_limit,
        )
        run_mech_nssp_daily_filter_state_fit(
            counts_path,
            Path(work_dir) / "state",
            loc=loc,
            population=surveillance.loc_pop,
            version_date=loaded_version,
            config_path=Path(config_path),
            revision_margin_days=revision_margin_days,
            n_threads=n_threads,
            timeout_seconds=timeout_seconds,
        )
        state = publish_filter_state(
            Path(work_dir) / "state", filter_state_root, **store
        )
    logger.info(
        "Published the %s filter state for %s through %s at %s.",
        disease,
        loc,
        state.filter_state_date,
        state.filter_state_dir,
    )
    return state
