"""Saved filter states for the mechanistic daily NSSP model, as files on disk.

A filter state is the directory `fit_state.jl` writes: parquet tables plus a
`manifest.toml`. Filter states live under a state root (the pipeline's output
directory) as

    {prefix}/mech_nssp_daily/{disease}/{result_set}/{state_date}/{LOCATION}/

and a location's newest one is the one forecasts resume. The manifest is copied
last, so a filter state exists once its manifest does. A published filter state is never
replaced; to withdraw one, delete its directory.
"""

import datetime as dt
import shutil
import tomllib
from dataclasses import dataclass
from pathlib import Path

STATE_MODEL = "mech_nssp_daily"
DEFAULT_STATE_PREFIX = "mech-states"
MANIFEST = "manifest.toml"


class MissingStateError(FileNotFoundError):
    """No saved filter state has been published for the requested location."""


@dataclass(frozen=True)
class SavedState:
    """One saved filter state and the facts the pipeline needs about it."""

    state_dir: Path
    state_date: dt.date
    report_date: dt.date | None
    start_date: dt.date
    n_ahead: int
    location: str
    disease: str
    provenance: dict


def _as_date(value: dt.date | str) -> dt.date:
    return value if isinstance(value, dt.date) else dt.date.fromisoformat(value)


def state_family_dir(
    state_root: Path | str,
    *,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_STATE_PREFIX,
) -> Path:
    """Directory holding one result set's filter states."""
    return Path(state_root) / prefix / STATE_MODEL / disease / result_set


def read_state(state_dir: Path, *, loc: str, disease: str) -> SavedState:
    """Read a filter state directory's manifest and check whom it was fitted for."""
    with (state_dir / MANIFEST).open("rb") as file:
        metadata = tomllib.load(file)["metadata"]
    inputs = metadata["inputs"]
    report_date = metadata.get("data_report_date")
    state = SavedState(
        state_dir=state_dir,
        state_date=_as_date(metadata["state_date"]),
        report_date=None if report_date is None else _as_date(report_date),
        start_date=_as_date(inputs["start_date"]),
        n_ahead=int(inputs["n_ahead"]),
        location=inputs["location"],
        disease=inputs["disease"],
        provenance=metadata.get("provenance", {}),
    )
    if state.location.upper() != loc.upper() or state.disease != disease:
        raise ValueError(
            f"The filter state at {state_dir} was fitted for {state.location.upper()} "
            f"{state.disease}, not {loc.upper()} {disease}."
        )
    return state


def resolve_state(
    state_root: Path | str,
    *,
    loc: str,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_STATE_PREFIX,
) -> SavedState:
    """
    Find the newest saved filter state for one location under a state root.

    That is the latest state date whose directory holds a manifest: the manifest
    is published last, so a directory with one is complete. A location with no
    filter state raises `MissingStateError`; a result set with none at all raises
    a plain `FileNotFoundError`, since that is a configuration problem and not
    one location that was never fitted.
    """
    state_root = Path(state_root)
    loc = loc.upper()
    family = state_family_dir(
        state_root, disease=disease, result_set=result_set, prefix=prefix
    )
    if not family.is_dir():
        raise FileNotFoundError(
            f"No saved filter states at {family}. Fit them first, or check state_root="
            f"{str(state_root)!r} and result_set={result_set!r}."
        )

    candidates = sorted(family.glob(f"*/{loc}/{MANIFEST}"))
    if not candidates:
        raise MissingStateError(
            f"No saved filter state for location {loc} under {family}."
        )
    return read_state(candidates[-1].parent, loc=loc, disease=disease)


def latest_fitted_report_date(
    state_root: Path | str,
    *,
    loc: str,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_STATE_PREFIX,
) -> dt.date | None:
    """Newest report vintage any published filter state for this location was fitted to."""
    family = state_family_dir(
        state_root, disease=disease, result_set=result_set, prefix=prefix
    )
    report_dates = []
    for manifest in family.glob(f"*/{loc.upper()}/{MANIFEST}"):
        state = read_state(manifest.parent, loc=loc, disease=disease)
        if state.report_date is not None:
            report_dates.append(state.report_date)
    return max(report_dates, default=None)


def publish_state(
    fitted_state_dir: Path,
    state_root: Path | str,
    *,
    loc: str,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_STATE_PREFIX,
) -> SavedState:
    """
    Copy a freshly fitted filter state into the state root.

    The tables are copied first and the manifest last, so a directory with a
    manifest is always complete, and a copy that was interrupted is redone by
    the next one. An existing filter state is never replaced.
    """
    state_root = Path(state_root)
    loc = loc.upper()
    fitted = read_state(fitted_state_dir, loc=loc, disease=disease)
    state_dir = (
        state_family_dir(
            state_root, disease=disease, result_set=result_set, prefix=prefix
        )
        / fitted.state_date.isoformat()
        / loc
    )
    if (state_dir / MANIFEST).exists():
        raise FileExistsError(
            f"A filter state for {loc} ending {fitted.state_date} is already published at "
            f"{state_dir}. Published filter states are never replaced; use a new result_set "
            "to refit the same days."
        )
    state_dir.mkdir(parents=True, exist_ok=True)
    tables = sorted(
        path.name
        for path in fitted_state_dir.iterdir()
        if path.is_file() and path.name != MANIFEST
    )
    for name in [*tables, MANIFEST]:
        shutil.copyfile(fitted_state_dir / name, state_dir / name)

    return read_state(state_dir, loc=loc, disease=disease)
