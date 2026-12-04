"""Saved filter states for the mechanistic daily NSSP model, as files on disk.

A state is the directory `fit_state.jl` writes: parquet tables plus a
`manifest.toml`. States live under a state root (the pipeline's output directory)
as

    {prefix}/mech_nssp_daily/{disease}/{result_set}/states/{state_date}/{LOCATION}/

with a pointer at ``{prefix}/mech_nssp_daily/{disease}/{result_set}/latest/{LOCATION}.json``
naming the newest one. A published state is never replaced, and a pointer only
moves forward in state date.
"""

import datetime as dt
import json
import os
import shutil
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

STATE_MODEL = "mech_nssp_daily"
DEFAULT_STATE_PREFIX = "mech-states"
MANIFEST = "manifest.toml"


class MissingStateError(FileNotFoundError):
    """No saved state has been published for the requested location."""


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
    source: Literal["pointer", "scan", "fit"]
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
    """Directory holding one result set's states and latest-state pointers."""
    return Path(state_root) / prefix / STATE_MODEL / disease / result_set


def read_state(
    state_dir: Path,
    *,
    loc: str,
    disease: str,
    source: Literal["pointer", "scan", "fit"],
) -> SavedState:
    """Read a state directory's manifest and check whom it was fitted for."""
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
        source=source,
        provenance=metadata.get("provenance", {}),
    )
    if state.location.upper() != loc.upper() or state.disease != disease:
        raise ValueError(
            f"The state at {state_dir} was fitted for {state.location.upper()} "
            f"{state.disease}, not {loc.upper()} {disease}."
        )
    return state


def _state_dir_from_pointer(
    pointer_path: Path, *, state_root: Path, loc: str
) -> tuple[Path, dt.date]:
    pointer = json.loads(pointer_path.read_text())
    if pointer["location"] != loc:
        raise ValueError(
            f"{pointer_path} names location {pointer['location']!r}, not {loc!r}"
        )
    # The pointer's path is relative to the state root.
    relative = Path(pointer["path"])
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError(f"{pointer_path} holds an invalid state path: {relative}")
    state_dir = state_root / relative
    absent = [
        name
        for name in {*pointer["files"], MANIFEST}
        if Path(name).name != name or not (state_dir / name).is_file()
    ]
    if absent:
        raise FileNotFoundError(
            f"{pointer_path} names a state at {state_dir} that is missing "
            f"{sorted(absent)}"
        )
    return state_dir, _as_date(pointer["state_date"])


def resolve_state(
    state_root: Path | str,
    *,
    loc: str,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_STATE_PREFIX,
) -> SavedState:
    """
    Find the newest saved state for one location under a state root.

    The location's pointer is followed when there is one. Without a pointer the
    newest state directory holding a manifest is used: the manifest is published
    last, so a directory with one is complete. A location with no state raises
    `MissingStateError`; a result set with no states at all raises a plain
    `FileNotFoundError`, since that is a configuration problem and not one
    location that was never fitted.
    """
    state_root = Path(state_root)
    loc = loc.upper()
    family = state_family_dir(
        state_root, disease=disease, result_set=result_set, prefix=prefix
    )
    if not family.is_dir():
        raise FileNotFoundError(
            f"No saved states at {family}. Fit them first, or check state_root="
            f"{str(state_root)!r} and result_set={result_set!r}."
        )

    pointer_path = family / "latest" / f"{loc}.json"
    pointer_state_date = None
    if pointer_path.is_file():
        state_dir, pointer_state_date = _state_dir_from_pointer(
            pointer_path, state_root=state_root, loc=loc
        )
        source = "pointer"
    else:
        candidates = sorted((family / "states").glob(f"*/{loc}/{MANIFEST}"))
        if not candidates:
            raise MissingStateError(
                f"No saved state for location {loc} under {family}."
            )
        state_dir = candidates[-1].parent
        source = "scan"

    state = read_state(state_dir, loc=loc, disease=disease, source=source)
    if pointer_state_date is not None and pointer_state_date != state.state_date:
        raise ValueError(
            f"{pointer_path} gives state date {pointer_state_date}, but the state at "
            f"{state_dir} ends on {state.state_date}."
        )
    return state


def latest_fitted_report_date(
    state_root: Path | str,
    *,
    loc: str,
    disease: str,
    result_set: str,
    prefix: str = DEFAULT_STATE_PREFIX,
) -> dt.date | None:
    """Newest report vintage any published state for this location was fitted to."""
    family = state_family_dir(
        state_root, disease=disease, result_set=result_set, prefix=prefix
    )
    report_dates = []
    for manifest in (family / "states").glob(f"*/{loc.upper()}/{MANIFEST}"):
        state = read_state(manifest.parent, loc=loc, disease=disease, source="scan")
        if state.report_date is not None:
            report_dates.append(state.report_date)
    return max(report_dates, default=None)


def _replace_file(path: Path, content: str) -> None:
    partial = path.with_name(f"{path.name}.partial")
    partial.write_text(content)
    os.replace(partial, path)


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
    Copy a freshly fitted state into the state root and point the location at it.

    The tables are copied first and the manifest last, so a directory with a
    manifest is always complete. An existing state is never replaced, and the
    pointer moves only to a later state date.
    """
    state_root = Path(state_root)
    loc = loc.upper()
    fitted = read_state(fitted_state_dir, loc=loc, disease=disease, source="fit")
    relative = (
        state_family_dir(Path(), disease=disease, result_set=result_set, prefix=prefix)
        / "states"
        / fitted.state_date.isoformat()
        / loc
    )
    state_dir = state_root / relative
    if (state_dir / MANIFEST).exists():
        raise FileExistsError(
            f"A state for {loc} ending {fitted.state_date} is already published at "
            f"{state_dir}. Published states are never replaced; use a new result_set "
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

    pointer_path = state_dir.parents[2] / "latest" / f"{loc}.json"
    pointer_path.parent.mkdir(exist_ok=True)
    current = (
        _as_date(json.loads(pointer_path.read_text())["state_date"])
        if pointer_path.is_file()
        else None
    )
    if current is None or current < fitted.state_date:
        _replace_file(
            pointer_path,
            json.dumps(
                {
                    "path": relative.as_posix(),
                    "state_date": fitted.state_date.isoformat(),
                    "report_date": (
                        None
                        if fitted.report_date is None
                        else fitted.report_date.isoformat()
                    ),
                    "location": loc,
                    "files": [*tables, MANIFEST],
                    "published_at": dt.datetime.now(dt.UTC).isoformat(
                        timespec="seconds"
                    ),
                },
                indent=2,
            ),
        )
    return read_state(state_dir, loc=loc, disease=disease, source="fit")
