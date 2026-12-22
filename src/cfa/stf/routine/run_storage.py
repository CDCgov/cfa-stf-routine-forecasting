"""Execution-scoped forecast storage and completed-fit discovery."""

import datetime as dt
import re
from collections.abc import Iterable
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal, NamedTuple, overload
from uuid import uuid4
from zoneinfo import ZoneInfo

from pydantic_core import to_json
from yaml12 import format_yaml

RUN_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2}_[\w-]+")
NEW_YORK = ZoneInfo("America/New_York")
COMPLETE_FIT_MARKER = "_COMPLETE"
SKIPPED_FIT_MARKER = "_SKIPPED"


class FitKey(NamedTuple):
    """Identity of a fit independent of its execution."""

    location: str
    disease: str
    model: str

    def directory(self, execution: Path) -> Path:
        return execution / self.location / self.disease / self.model


class FitSnapshot(NamedTuple):
    """Latest completed and skipped fit directories for distinct keys."""

    completed: dict[FitKey, Path]
    skipped: dict[FitKey, Path]


def _atomic_write(path: Path, content: bytes) -> None:
    """Stage a file on the same filesystem and clean up after publication or failure."""
    with TemporaryDirectory(prefix=f".{path.name}.", dir=path.parent) as staging:
        temporary = Path(staging) / path.name
        temporary.write_bytes(content)
        temporary.replace(path)


def write_json(path: Path, value: dict) -> None:
    """Serialize metadata and atomically replace the destination file."""
    _atomic_write(path, to_json(value, indent=2))


def mark_fit_complete(directory: Path) -> None:
    """Publish a completion marker with a fresh ID for this publication."""
    _atomic_write(directory / COMPLETE_FIT_MARKER, uuid4().hex.encode("ascii"))


def fit_publication_id(directory: Path) -> str | None:
    """Read the completed fit ID, or None for a legacy empty marker."""
    return (directory / COMPLETE_FIT_MARKER).read_text(encoding="ascii") or None


def execution_directory(
    base: Path, started: dt.datetime, execution_id: str, config: dict
) -> Path:
    """Create the deterministic directory shared by workers of one execution."""
    started = started.astimezone(NEW_YORK)
    name = started.strftime("%Y-%m-%d-%H-%M-%S")
    directory = base / f"{name}_{execution_id}"
    directory.mkdir(parents=True, exist_ok=True)
    write_json(
        directory / "execution.json",
        {
            "execution_id": execution_id,
            "started_at": started.isoformat(),
        },
    )
    _atomic_write(directory / "run_config.yaml", format_yaml(config).encode("utf-8"))
    return directory


def dagster_execution_directory(context, base: Path) -> Path:
    record = context.instance.get_run_record_by_id(context.run_id)
    if record is None or record.start_time is None:
        raise RuntimeError("Dagster execution has no persisted start time")
    return execution_directory(
        base,
        dt.datetime.fromtimestamp(record.start_time, dt.UTC),
        context.run_id,
        context.run.run_config,
    )


def standalone_directory(base: Path, config: dict) -> Path:
    if (base / "execution.json").is_file():
        return base
    return execution_directory(base, dt.datetime.now(dt.UTC), uuid4().hex, config)


@overload
def find_fits(
    base: Path,
    keys: Iterable[FitKey] | None = None,
    *,
    keep: Literal["earliest", "latest"] = "latest",
) -> dict[FitKey, Path]: ...


@overload
def find_fits(
    base: Path,
    keys: Iterable[FitKey] | None = None,
    *,
    keep: Literal["all"],
) -> dict[FitKey, list[Path]]: ...


def find_fits(
    base: Path,
    keys: Iterable[FitKey] | None = None,
    *,
    keep: Literal["all", "earliest", "latest"] = "latest",
) -> dict[FitKey, Path] | dict[FitKey, list[Path]]:
    """Find completed fits, ordered by execution directory name.

    With "latest" (the default), a skip supersedes earlier completed fits for
    the same key. "earliest" and "all" report historical completed fits.
    Supplied keys restrict filesystem lookups; missing fits are omitted.
    """
    if keep not in ("all", "earliest", "latest"):
        raise ValueError('keep must be "all", "earliest", or "latest"')
    selected = _find_fit_markers(base, keys, keep=keep)
    if keep == "all":
        return {
            key: [marker.parent for marker in markers]
            for key, markers in selected.items()
        }
    return {
        key: markers[0].parent
        for key, markers in selected.items()
        if markers[0].name == COMPLETE_FIT_MARKER
    }


def find_latest_fit_outcomes(base: Path) -> FitSnapshot:
    """Find the latest recorded outcome for each fit in one scan."""
    completed: dict[FitKey, Path] = {}
    skipped: dict[FitKey, Path] = {}
    for key, (marker,) in _find_fit_markers(base, None, keep="latest").items():
        if marker.name == SKIPPED_FIT_MARKER:
            skipped[key] = marker.parent
        else:
            completed[key] = marker.parent
    return FitSnapshot(completed, skipped)


def _find_fit_markers(
    base: Path,
    keys: Iterable[FitKey] | None,
    *,
    keep: Literal["all", "earliest", "latest"],
) -> dict[FitKey, list[Path]]:
    requested = None if keys is None else set(keys)
    if requested is not None and not requested:
        return {}
    selected: dict[FitKey, list[Path]] = {}
    # A successful retry publishes _COMPLETE before clearing its prior skip.
    marker_names = (
        (SKIPPED_FIT_MARKER, COMPLETE_FIT_MARKER)
        if keep == "latest"
        else (COMPLETE_FIT_MARKER,)
    )
    for directory in sorted(base.iterdir(), reverse=keep == "latest"):
        if not directory.is_dir() or not RUN_PATTERN.fullmatch(directory.name):
            continue
        if requested is None:
            markers = (
                sorted(
                    directory.glob("*/*/*/_*"),
                    key=lambda marker: marker.name != SKIPPED_FIT_MARKER,
                )
                if keep == "latest"
                else directory.glob(f"*/*/*/{COMPLETE_FIT_MARKER}")
            )
        else:
            pending = requested if keep == "all" else requested - selected.keys()
            if not pending:
                break
            markers = (
                key.directory(directory) / name
                for key in pending
                for name in marker_names
            )
        for marker in markers:
            fit = marker.parent
            key = FitKey(fit.parent.parent.name, fit.parent.name, fit.name)
            if keep != "all" and key in selected:
                continue
            if marker.name not in marker_names or not marker.is_file():
                continue
            selected.setdefault(key, []).append(marker)
    return selected
