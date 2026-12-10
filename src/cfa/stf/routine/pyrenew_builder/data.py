"""Prepare routine NHSN and NSSP feeds using PyRenew's dated observation API."""

from datetime import timedelta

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


def prepare_data(
    model: MultiSignalModel, surveillance: SurveillanceInputs, *, location: str
) -> ModelData:
    """Align the model's daily ED visits and Saturday-ending hospital counts.

    Feeds must already be filtered to the requested disease and training window.
    Missing dates are left to modeldata; null values remain missing observations.
    NSSP's reporting cutoff is its selected version date minus one day, preserving
    the former HEW reporting-age convention even when NHSN ends later.
    """
    unknown = set(model.observations) - {"hospital", "ed"}
    if unknown:
        raise ValueError(f"Unsupported observation processes: {sorted(unknown)}")
    observations = {}
    if "hospital" in model.observations:
        if surveillance.nhsn is None:
            raise ValueError("Hospital models require NHSN observations")
        frame = surveillance.nhsn.data
        _check_location(frame, location, "NHSN")
        observations["hospital"] = ObservationData(frame["date"], frame["value"])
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
            reporting_cutoff_date=(
                surveillance.nssp.freshness.selected_version_date - timedelta(days=1)
            ),
        )
    return prepare_model_data(
        model, observations, subpopulations=SubpopulationData([(location, 1.0)])
    )
