import datetime as dt
import logging
from collections.abc import Collection
from dataclasses import dataclass, replace
from typing import ClassVar, Literal, get_args

import polars as pl
from cfa.stf.data import (
    get_nhsn_hrd,
    get_nssp,
    resolve_nhsn_hrd_version,
    resolve_nssp_version,
)
from cfa.stf.forecasttools import get_us_loc_pop_tbl

from cfa.stf.routine.utils.data_utils import aggregate_nssp_to_epiweekly

DataResolution = Literal["daily", "epiweekly"]
ForecastSourceName = Literal["nssp", "nhsn"]
_DATA_RESOLUTIONS = frozenset(get_args(DataResolution))
_FORECAST_SOURCE_NAMES = frozenset(get_args(ForecastSourceName))


@dataclass(frozen=True)
class DataFreshness:
    source: str
    selected_version_date: dt.date
    forecast_date: dt.date
    is_stale: bool
    reason: str


@dataclass(frozen=True)
class ForecastSourceData:
    data: pl.DataFrame
    freshness: DataFreshness
    resolution: DataResolution

    def __post_init__(self) -> None:
        if self.resolution not in _DATA_RESOLUTIONS:
            raise ValueError(
                f"Unsupported {type(self).__name__} resolution: {self.resolution}"
            )

    @property
    def step_size(self) -> int:
        """Number of days represented by one observation."""
        return 7 if self.resolution == "epiweekly" else 1

    def _training_dates(self) -> pl.Series:
        training_dates = self.data.filter(pl.col("data_type") == "train").get_column(
            "date"
        )
        if training_dates.is_empty():
            raise ValueError(f"{type(self).__name__} has no training observations")
        return training_dates

    @property
    def first_training_date(self) -> dt.date:
        """First observed date among rows retained for training."""
        return self._training_dates().min()

    @property
    def last_training_date(self) -> dt.date:
        """Final observed date among rows retained for training."""
        return self._training_dates().max()


@dataclass(frozen=True)
class NSSPData(ForecastSourceData):
    pass


@dataclass(frozen=True)
class NHSNData(ForecastSourceData):
    resolution: ClassVar[Literal["epiweekly"]] = "epiweekly"
    prelim: bool


@dataclass(frozen=True)
class SurveillanceInputs:
    """Loaded surveillance data and associated reference metadata."""

    loc_pop: int
    nssp: NSSPData | None = None
    nhsn: NHSNData | None = None

    def __post_init__(self) -> None:
        if self.nssp is None and self.nhsn is None:
            raise ValueError("SurveillanceInputs requires at least one data source")

    @property
    def sources(self) -> tuple[ForecastSourceData, ...]:
        return tuple(source for source in (self.nssp, self.nhsn) if source is not None)

    @property
    def freshness(self) -> tuple[DataFreshness, ...]:
        return tuple(source.freshness for source in self.sources)

    @property
    def is_stale(self) -> bool:
        return any(record.is_stale for record in self.freshness)


@dataclass(frozen=True)
class NSSPVintage:
    """One location's daily counts for one disease, as one NSSP version held them."""

    version_date: dt.date
    data: pl.DataFrame


def load_nssp_vintage(
    *,
    loc_abb: str,
    disease: str,
    as_of: dt.date,
) -> NSSPVintage | None:
    """
    Load the newest comprehensive NSSP version published on or before a date.

    This is a thin wrap around `get_nssp` that returns the version's date and its
    ``date`` and ``value`` columns, oldest first, or None when no version is that
    old.
    """
    version = resolve_nssp_version(
        dataset="comprehensive",
        # Versions carry a time of day; take any published during the day.
        as_of=dt.datetime.combine(as_of, dt.time.max),
    )
    if not isinstance(version, dt.datetime):
        return None
    data = get_nssp(
        disease=disease,
        state_abb=loc_abb,
        dataset="comprehensive",
        as_of=version,
        lazy=False,
    )
    return NSSPVintage(
        version_date=version.date(),
        data=data.filter(pl.col("date") < version.date())
        .select("date", pl.col("value").cast(pl.Float64))
        .drop_nulls()
        .sort("date"),
    )


def resolve_latest_nssp_version() -> dt.datetime:
    version = resolve_nssp_version(dataset="comprehensive")
    if not isinstance(version, dt.datetime):
        raise ValueError("No dated comprehensive NSSP gold version found")
    return version


def _normalize_nssp_data(
    source_data: pl.DataFrame,
    *,
    max_allowed_training_date: dt.date,
) -> pl.DataFrame:
    """Normalize disease and total ED visits without a wide-format round trip."""
    observed_diseases = (
        source_data.filter(pl.col("disease") != "total")
        .get_column("disease")
        .unique()
        .sort()
        .to_list()
    )
    if len(observed_diseases) != 1:
        raise ValueError(
            f"Expected exactly one non-total NSSP disease; found {observed_diseases}"
        )

    index_columns = ["date", "state_abb"]
    observed = source_data.filter(pl.col("disease") != "total").select(
        *index_columns,
        pl.col("value").alias("observed_ed_visits"),
    )
    totals = source_data.filter(pl.col("disease") == "total").select(
        *index_columns,
        pl.col("value").alias("total_ed_visits"),
    )
    visits = observed.join(
        totals,
        on=index_columns,
        how="full",
        coalesce=True,
        validate="1:1",
    )

    return (
        pl.concat(
            [
                visits.select(
                    *index_columns,
                    pl.lit("observed_ed_visits").alias(".variable"),
                    pl.col("observed_ed_visits").alias(".value"),
                ),
                visits.select(
                    *index_columns,
                    pl.lit("other_ed_visits").alias(".variable"),
                    (pl.col("total_ed_visits") - pl.col("observed_ed_visits")).alias(
                        ".value"
                    ),
                ),
            ]
        )
        .with_columns(
            data_type=pl.when(pl.col("date") <= max_allowed_training_date)
            .then(pl.lit("train"))
            .otherwise(pl.lit("eval")),
            resolution=pl.lit("daily"),
        )
        .sort("date", "state_abb", ".variable")
    )


def _load_dataops_nssp(
    *,
    loc_abb: str,
    disease: str,
    min_allowed_training_date: dt.date,
    max_allowed_training_date: dt.date,
    forecast_date: dt.date,
) -> NSSPData:
    version = resolve_latest_nssp_version()
    source_data = get_nssp(
        disease=[disease, "total"],
        state_abb=loc_abb,
        dataset="comprehensive",
        as_of=version,
        start_date=min_allowed_training_date,
        lazy=False,
    )
    freshness = nssp_freshness(
        selected_version_date=version.date(),
        forecast_date=forecast_date,
    )
    data = _normalize_nssp_data(
        source_data,
        max_allowed_training_date=max_allowed_training_date,
    )
    return NSSPData(data=data, freshness=freshness, resolution="daily")


def resolve_latest_nhsn_release() -> tuple[bool, dt.datetime]:
    """Return the preliminary flag and timestamp of the latest NHSN release."""
    prelim_version = resolve_nhsn_hrd_version(prelim=True)
    final_version = resolve_nhsn_hrd_version(prelim=False)
    if not isinstance(prelim_version, dt.datetime):
        raise ValueError("No dated NHSN preliminary version found")
    if not isinstance(final_version, dt.datetime):
        raise ValueError("No dated NHSN final version found")
    if prelim_version >= final_version:
        return True, prelim_version
    return False, final_version


def _load_dataops_nhsn(
    *,
    disease: str,
    loc_abb: str,
    min_allowed_training_date: dt.date,
    max_allowed_training_date: dt.date,
    forecast_date: dt.date,
) -> NHSNData:
    prelim, version = resolve_latest_nhsn_release()
    source_data = get_nhsn_hrd(
        disease=disease,
        state_abb=loc_abb,
        prelim=prelim,
        as_of=version,
        start_date=min_allowed_training_date,
        lazy=False,
    )
    freshness = nhsn_freshness(
        selected_version_date=version.date(),
        forecast_date=forecast_date,
    )
    data = (
        source_data.filter(pl.col("date") >= min_allowed_training_date)
        .with_columns(
            data_type=pl.when(pl.col("date") <= max_allowed_training_date)
            .then(pl.lit("train"))
            .otherwise(pl.lit("eval")),
            resolution=pl.lit("epiweekly"),
        )
        .select(
            "date",
            "state_abb",
            "value",
            "data_type",
            "resolution",
        )
    )
    return NHSNData(
        data=data,
        freshness=freshness,
        prelim=prelim,
    )


def nssp_freshness(
    *,
    selected_version_date: dt.date,
    forecast_date: dt.date,
) -> DataFreshness:
    is_stale = selected_version_date != forecast_date
    reason = (
        f"NSSP version {selected_version_date} does not match run date {forecast_date}"
        if is_stale
        else "NSSP version matches run date"
    )
    return DataFreshness(
        source="nssp",
        selected_version_date=selected_version_date,
        forecast_date=forecast_date,
        is_stale=is_stale,
        reason=reason,
    )


def nhsn_freshness(
    *,
    selected_version_date: dt.date,
    forecast_date: dt.date,
) -> DataFreshness:
    is_data_pub_day = forecast_date.weekday() in {2, 4}

    if is_data_pub_day:
        is_stale = selected_version_date != forecast_date
        if is_stale:
            reason = (
                f"NHSN version {selected_version_date} does not match run date "
                f"{forecast_date}"
            )
        else:
            reason = "NHSN version matches run date"
    else:
        age_days = (forecast_date - selected_version_date).days
        is_stale = age_days >= 7
        if is_stale:
            reason = f"NHSN version {selected_version_date} is not less than a week old"
        else:
            reason = f"NHSN version is {age_days} days old"

    return DataFreshness(
        source="nhsn",
        selected_version_date=selected_version_date,
        forecast_date=forecast_date,
        is_stale=is_stale,
        reason=reason,
    )


def apply_freshness_policy(
    freshness: tuple[DataFreshness, ...],
    *,
    fail_on_stale_data: bool,
    logger: logging.Logger,
) -> None:
    for record in freshness:
        logger.info(
            "Input data freshness: source=%s version=%s forecast_date=%s status=%s (%s)",
            record.source,
            record.selected_version_date,
            record.forecast_date,
            "stale" if record.is_stale else "fresh",
            record.reason,
        )

    stale_records = [record for record in freshness if record.is_stale]
    if not stale_records:
        return

    reasons = "; ".join(record.reason for record in stale_records)
    message = f"Stale input data: {reasons}"
    if fail_on_stale_data:
        raise RuntimeError(message)
    logger.warning(message)


def load_surveillance_inputs(
    *,
    disease: str,
    loc_abb: str,
    forecast_date: dt.date,
    min_allowed_training_date: dt.date,
    max_allowed_training_date: dt.date,
    sources: Collection[ForecastSourceName],
    ed_visit_input_resolution: DataResolution = "daily",
    fail_on_stale_data: bool = False,
    logger: logging.Logger | None = None,
) -> SurveillanceInputs:
    logger = logger or logging.getLogger(__name__)
    requested_sources = frozenset(sources)
    if not requested_sources:
        raise ValueError("At least one forecast data source is required")
    if invalid_sources := requested_sources - _FORECAST_SOURCE_NAMES:
        invalid = ", ".join(sorted(invalid_sources))
        raise ValueError(f"Unknown forecast data source(s): {invalid}")

    nssp = None
    nhsn = None
    freshness = []
    if "nssp" in requested_sources:
        nssp = _load_dataops_nssp(
            loc_abb=loc_abb,
            disease=disease,
            min_allowed_training_date=min_allowed_training_date,
            max_allowed_training_date=max_allowed_training_date,
            forecast_date=forecast_date,
        )
        if ed_visit_input_resolution == "epiweekly":
            logger.info("Aggregating ED visits to epiweekly resolution...")
            nssp = replace(
                nssp,
                data=aggregate_nssp_to_epiweekly(nssp.data),
                resolution="epiweekly",
            )
        freshness.append(nssp.freshness)

    if "nhsn" in requested_sources:
        nhsn = _load_dataops_nhsn(
            disease=disease,
            loc_abb=loc_abb,
            min_allowed_training_date=min_allowed_training_date,
            max_allowed_training_date=max_allowed_training_date,
            forecast_date=forecast_date,
        )
        freshness.append(nhsn.freshness)

    apply_freshness_policy(
        tuple(freshness),
        fail_on_stale_data=fail_on_stale_data,
        logger=logger,
    )

    loc_pop = (
        get_us_loc_pop_tbl().filter(pl.col("abbr") == loc_abb).item(0, "population")
    )
    return SurveillanceInputs(
        loc_pop=loc_pop,
        nssp=nssp,
        nhsn=nhsn,
    )
