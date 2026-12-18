"""Prepare routine NHSN and NSSP feeds using PyRenew's dated observation API."""

from collections.abc import Mapping
from datetime import date, timedelta

import polars as pl
from pyrenew.model import MultiSignalModel
from pyrenew.modeldata import (
    ModelData,
    ObservationData,
    SubpopulationData,
    prepare_model_data,
)

from cfa.stf.routine.data.data_access import SurveillanceInputs


def _check_location(frame: pl.DataFrame, location: str, source: str) -> None:
    """Reject empty feeds and feeds containing a different location."""
    if frame.is_empty() or set(frame["state_abb"].to_list()) != {location}:
        raise ValueError(f"{source} must contain observations for only {location}")


def resolve_reporting_cutoff_dates(
    model: MultiSignalModel,
    surveillance: SurveillanceInputs,
    overrides: Mapping[str, date] | None = None,
) -> dict[str, date]:
    """Resolve reporting reference dates for preparation and run provenance."""
    cutoffs = dict(overrides) if overrides is not None else {}
    unknown = set(cutoffs) - set(model.observations)
    if unknown:
        raise ValueError(
            f"Reporting cutoffs refer to unconfigured observations: {sorted(unknown)}"
        )
    for name in cutoffs:
        if model.observations[name].right_truncation_rv is None:
            raise ValueError(
                f"Observation {name!r}: reporting cutoff requires reporting adjustment"
            )
    if "ed" in model.observations:
        if surveillance.nssp is None:
            raise ValueError("ED models require NSSP observations")
        cutoffs.setdefault(
            "ed", surveillance.nssp.freshness.selected_version_date - timedelta(days=1)
        )
    return cutoffs


def prepare_data(
    model: MultiSignalModel,
    surveillance: SurveillanceInputs,
    *,
    location: str,
    reporting_cutoff_dates: Mapping[str, date] | None = None,
) -> ModelData:
    """Align the model's daily ED visits and Saturday-ending hospital counts.

    Feeds must already be filtered to the requested disease and training window.
    Missing dates are left to modeldata; null values remain missing observations.
    Set reporting_cutoff_dates by model observation name ("ed" or "hospital").
    Cutoffs require a reporting-adjusted observation process; the selected models
    adjust only ED reporting. Omitted ED cutoffs default to the selected NSSP
    version date minus one day, even when NHSN ends later.

    A cutoff is the reporting reference date, not an observation-window filter.
    Events on that date have reporting proportion reporting_delay_pmf[0]. Later
    ED dates contribute no likelihood, but remain in aligned_observations and
    retain their influence on the training bounds. Filter input rows separately
    to remove observations from the calendar entirely.
    """
    unknown = set(model.observations) - {"hospital", "ed"}
    if unknown:
        raise ValueError(f"Unsupported observation processes: {sorted(unknown)}")
    cutoffs = resolve_reporting_cutoff_dates(
        model, surveillance, reporting_cutoff_dates
    )
    observations = {}
    if "hospital" in model.observations:
        if surveillance.nhsn is None:
            raise ValueError("Hospital models require NHSN observations")
        frame = surveillance.nhsn.data
        _check_location(frame, location, "NHSN")
        observations["hospital"] = ObservationData(
            frame["date"], frame["value"], reporting_cutoff_date=cutoffs.get("hospital")
        )
    if "ed" in model.observations:
        if surveillance.nssp is None:
            raise ValueError("ED models require NSSP observations")
        if surveillance.nssp.resolution != "daily":
            raise ValueError("These builder models require daily NSSP observations")
        frame = surveillance.nssp.data.filter(
            pl.col(".variable") == "observed_ed_visits"
        )
        _check_location(frame, location, "NSSP")
        observations["ed"] = ObservationData(
            frame["date"],
            frame[".value"],
            reporting_cutoff_date=cutoffs["ed"],
        )
    return prepare_model_data(
        model,
        observations,
        population_size=surveillance.loc_pop,
        subpopulations=SubpopulationData([(location, 1.0)]),
    )
