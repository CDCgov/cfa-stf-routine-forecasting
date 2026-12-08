"""Saved filter states for the mechanistic daily NSSP model, as files on disk.

A filter state is the directory `fit_filter_state.jl` writes: parquet tables plus a
`manifest.toml`. Filter states live under a state root (the pipeline's output
directory) as

    {prefix}/mech_nssp_daily/{disease}/{result_set}/{filter_state_date}/{LOCATION}/

and a location's newest one is the one forecasts resume. The manifest is copied
last, so a filter state exists once its manifest does. A published filter state is never
replaced; to withdraw one, delete its directory.
"""

import datetime as dt
import shutil
import tomllib
from dataclasses import dataclass
from pathlib import Path

FILTER_STATE_MODEL = "mech_nssp_daily"
DEFAULT_FILTER_STATE_PREFIX = "mech-states"
MANIFEST = "manifest.toml"


class MissingFilterStateError(FileNotFoundError):
    """No saved filter state has been published for the requested location."""


@dataclass(frozen=True)
class SavedFilterState:
    """One saved filter state and the facts the pipeline needs about it."""

    filter_state_dir: Path
    filter_state_date: dt.date
    report_date: dt.date | None
    start_date: dt.date
    n_ahead: int
    location: str
    disease: str
    provenance: dict


def _as_date(value: dt.date | str) -> dt.date:
    return value if isinstance(value, dt.date) else dt.date.fromisoformat(value)


def filter_state_family_dir(
    filter_state_root: Path | str,
    *,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_FILTER_STATE_PREFIX,
) -> Path:
    """Directory holding one result set's filter states."""
    return Path(filter_state_root) / prefix / FILTER_STATE_MODEL / disease / result_set


def read_filter_state(
    filter_state_dir: Path, *, loc: str, disease: str
) -> SavedFilterState:
    """Read a filter state directory's manifest and check whom it was fitted for."""
    with (filter_state_dir / MANIFEST).open("rb") as file:
        metadata = tomllib.load(file)["metadata"]
    inputs = metadata["inputs"]
    report_date = metadata.get("data_report_date")
    state = SavedFilterState(
        filter_state_dir=filter_state_dir,
        filter_state_date=_as_date(metadata["filter_state_date"]),
        report_date=None if report_date is None else _as_date(report_date),
        start_date=_as_date(inputs["start_date"]),
        n_ahead=int(inputs["n_ahead"]),
        location=inputs["location"],
        disease=inputs["disease"],
        provenance=metadata.get("provenance", {}),
    )
    if state.location.upper() != loc.upper() or state.disease != disease:
        raise ValueError(
            f"The filter state at {filter_state_dir} was fitted for {state.location.upper()} "
            f"{state.disease}, not {loc.upper()} {disease}."
        )
    return state


def resolve_filter_state(
    filter_state_root: Path | str,
    *,
    loc: str,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_FILTER_STATE_PREFIX,
    forecast_date: dt.date | None = None,
) -> SavedFilterState:
    """
    Find the newest saved filter state for one location under a state root.

    That is the latest state date whose directory holds a manifest: the manifest
    is published last, so a directory with one is complete. With `forecast_date`,
    filter states fitted to data released after that date are passed over. A
    location with no such filter state raises `MissingFilterStateError`; a result set with none at all raises
    a plain `FileNotFoundError`, since that is a configuration problem and not
    one location that was never fitted.
    """
    filter_state_root = Path(filter_state_root)
    loc = loc.upper()
    family = filter_state_family_dir(
        filter_state_root, disease=disease, result_set=result_set, prefix=prefix
    )
    if not family.is_dir():
        raise FileNotFoundError(
            f"No saved filter states at {family}. Fit them first, or check filter_state_root="
            f"{str(filter_state_root)!r} and result_set={result_set!r}."
        )

    for manifest in sorted(family.glob(f"*/{loc}/{MANIFEST}"), reverse=True):
        state = read_filter_state(manifest.parent, loc=loc, disease=disease)
        released = state.report_date
        if forecast_date is None or released is None or released <= forecast_date:
            return state
    raise MissingFilterStateError(
        f"No saved filter state for location {loc} under {family}"
        + ("." if forecast_date is None else f" fitted to data out by {forecast_date}.")
    )


def latest_fitted_report_date(
    filter_state_root: Path | str,
    *,
    loc: str,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_FILTER_STATE_PREFIX,
) -> dt.date | None:
    """Newest report vintage any published filter state for this location was fitted to."""
    family = filter_state_family_dir(
        filter_state_root, disease=disease, result_set=result_set, prefix=prefix
    )
    report_dates = []
    for manifest in family.glob(f"*/{loc.upper()}/{MANIFEST}"):
        state = read_filter_state(manifest.parent, loc=loc, disease=disease)
        if state.report_date is not None:
            report_dates.append(state.report_date)
    return max(report_dates, default=None)


def publish_filter_state(
    fitted_filter_state_dir: Path,
    filter_state_root: Path | str,
    *,
    loc: str,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_FILTER_STATE_PREFIX,
) -> SavedFilterState:
    """
    Copy a freshly fitted filter state into the state root.

    The tables are copied first and the manifest last, so a directory with a
    manifest is always complete, and a copy that was interrupted is redone by
    the next one. An existing filter state is never replaced.
    """
    filter_state_root = Path(filter_state_root)
    loc = loc.upper()
    fitted = read_filter_state(fitted_filter_state_dir, loc=loc, disease=disease)
    filter_state_dir = (
        filter_state_family_dir(
            filter_state_root, disease=disease, result_set=result_set, prefix=prefix
        )
        / fitted.filter_state_date.isoformat()
        / loc
    )
    if (filter_state_dir / MANIFEST).exists():
        raise FileExistsError(
            f"A filter state for {loc} ending {fitted.filter_state_date} is already published at "
            f"{filter_state_dir}. Published filter states are never replaced; use a new result_set "
            "to refit the same days."
        )
    filter_state_dir.mkdir(parents=True, exist_ok=True)
    tables = sorted(
        path.name
        for path in fitted_filter_state_dir.iterdir()
        if path.is_file() and path.name != MANIFEST
    )
    for name in [*tables, MANIFEST]:
        shutil.copyfile(fitted_filter_state_dir / name, filter_state_dir / name)

    return read_filter_state(filter_state_dir, loc=loc, disease=disease)
