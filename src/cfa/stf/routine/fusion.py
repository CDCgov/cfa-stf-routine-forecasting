"""Fusion recipes, materialization, and provenance validation."""

import datetime as dt
import json
import logging
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from cfa.stf.routine.run_storage import (
    COMPLETE_FIT_MARKER,
    SKIPPED_FIT_MARKER,
    FitKey,
    fit_publication_id,
    mark_fit_complete,
    write_json,
)
from cfa.stf.routine.utils.postprocess_model_fit import postprocess_model_fit_dir
from cfa.stf.routine.utils.prop_utils import (
    InvalidFusionSamplesError,
    create_prop_fusion,
    validate_forecast_date_coverage,
)


@dataclass(frozen=True)
class FusionSpec:
    """Input models and aggregation settings shared by fusion and provenance checks."""

    numerator: str
    other: str
    aggregate_num: bool = False
    aggregate_other: bool = False

    @property
    def model_name(self) -> str:
        numerator = (
            f"epiweekly_aggregated_{self.numerator}"
            if self.aggregate_num
            else self.numerator
        )
        other = (
            f"epiweekly_aggregated_{self.other}" if self.aggregate_other else self.other
        )
        return f"prop_{numerator}_{other}"

    def input_keys(self, location: str, disease: str) -> tuple[FitKey, FitKey]:
        return (
            FitKey(location, disease, self.numerator),
            FitKey(location, disease, self.other),
        )


PYRENEW_E_FABLE_EPIWEEKLY = FusionSpec(
    "pyrenew_e", "epiweekly_fable_e_other", aggregate_num=True
)
PYRENEW_HE_FABLE_EPIWEEKLY = FusionSpec(
    "pyrenew_he", "epiweekly_fable_e_other", aggregate_num=True
)

FUSION_SPECS = (
    PYRENEW_E_FABLE_EPIWEEKLY,
    PYRENEW_HE_FABLE_EPIWEEKLY,
)

# Increment when fusion computation, validation, or per-fit publication changes.
FUSION_OUTPUT_VERSION = 1


def _resolved_sources(sources: object) -> list[str] | None:
    if (
        not isinstance(sources, list)
        or len(sources) != 2
        or not all(isinstance(source, str) for source in sources)
    ):
        return None
    return [str(Path(source).resolve()) for source in sources]


def _can_reuse_fusion(path: Path, provenance: dict) -> bool:
    if (
        not (path / COMPLETE_FIT_MARKER).is_file()
        or (path / SKIPPED_FIT_MARKER).is_file()
    ):
        return False
    try:
        recorded = json.loads((path / "metadata.json").read_text())
    except (FileNotFoundError, ValueError):
        return False
    return (
        isinstance(recorded, dict)
        and all(
            recorded.get(field) == value
            for field, value in provenance.items()
            if field != "sources"
        )
        and _resolved_sources(recorded.get("sources"))
        == _resolved_sources(provenance["sources"])
    )


def _same_source_publications(sources: Iterable[Path], recorded: object) -> bool:
    try:
        return [fit_publication_id(source) for source in sources] == recorded
    except FileNotFoundError:
        return False


def materialize_fusion(
    spec: FusionSpec,
    inputs: dict[FitKey, Path],
    execution: Path,
    location: str,
    disease: str,
    *,
    logger: logging.Logger | None = None,
) -> Path | None:
    """Reuse a matching fusion in `inputs` or compute and publish a new one.

    Pass the latest completed fits for this forecast date to enable reuse.
    Return None if the new fusion has invalid samples.
    """
    keys = spec.input_keys(location, disease)
    missing = [key for key in keys if key not in inputs]
    if missing:
        raise FileNotFoundError(f"Missing completed fusion inputs: {missing}")
    numerator, other = (inputs[key] for key in keys)
    sources = (numerator, other)
    publication_ids = [fit_publication_id(source) for source in sources]
    metadata, other_metadata = (
        json.loads((path / "metadata.json").read_text()) for path in sources
    )
    window = {field: metadata[field] for field in ("forecast_date", "forecast_through")}
    if any(other_metadata[field] != value for field, value in window.items()):
        raise ValueError("Fusion input forecast windows differ")
    origin = dt.date.fromisoformat(window["forecast_date"])

    def check_source_publications() -> None:
        if not _same_source_publications(sources, publication_ids):
            raise RuntimeError(
                f"Fusion input publication changed during processing: {sources}. "
                "Rerun the fusion with completed inputs."
            )

    provenance = {
        "model": spec.model_name,
        "location": location,
        "disease": disease,
        **window,
        "sources": [str(source) for source in sources],
        "source_publication_ids": publication_ids,
        "fusion_output_version": FUSION_OUTPUT_VERSION,
    }
    key = FitKey(location, disease, spec.model_name)
    previous = inputs.get(key)
    if (
        previous is not None
        and None not in publication_ids
        and _can_reuse_fusion(previous, provenance)
    ):
        check_source_publications()
        return previous

    destination = key.directory(execution)
    destination.mkdir(parents=True, exist_ok=True)
    skip_marker = destination / SKIPPED_FIT_MARKER
    (destination / COMPLETE_FIT_MARKER).unlink(missing_ok=True)
    try:
        samples = create_prop_fusion(
            numerator_dir=numerator,
            other_dir=other,
            destination_dir=destination,
            aggregate_num=spec.aggregate_num,
            aggregate_other=spec.aggregate_other,
        )
    except InvalidFusionSamplesError as error:
        check_source_publications()
        write_json(skip_marker, {**provenance, "reason": str(error)})
        (logger or logging.getLogger(__name__)).warning(
            "Skipping fusion for location=%s, disease=%s, model=%s: %s",
            location,
            disease,
            spec.model_name,
            error,
        )
        return None
    validate_forecast_date_coverage(
        samples, origin, dt.date.fromisoformat(window["forecast_through"])
    )
    write_json(destination / "metadata.json", provenance)
    postprocess_model_fit_dir(destination, forecast_date=origin)
    check_source_publications()
    mark_fit_complete(destination)
    skip_marker.unlink(missing_ok=True)
    return destination


def validate_fusion_sources(snapshot: dict[FitKey, Path]) -> None:
    """Raise if a fusion's recorded inputs differ from the selected completed fits."""
    specs = {spec.model_name: spec for spec in FUSION_SPECS}
    for key, path in snapshot.items():
        if not key.model.startswith("prop_"):
            continue
        spec = specs.get(key.model)
        if spec is None:
            raise ValueError(f"Unknown fusion recipe {key.model!r} at {path}")
        selected = [
            snapshot[source]
            for source in spec.input_keys(key.location, key.disease)
            if source in snapshot
        ]
        expected = [str(source.resolve()) for source in selected]
        metadata = json.loads((path / "metadata.json").read_text())
        sources = metadata.get("sources", [])
        # Legacy provenance has paths only and matches only legacy input markers.
        publication_ids = metadata.get("source_publication_ids", [None, None])
        if _resolved_sources(sources) != expected or not _same_source_publications(
            selected, publication_ids
        ):
            raise ValueError(
                f"Stale fusion at {path}: recorded sources {sources!r} or their "
                f"publication IDs do not match the latest completed inputs {expected!r}. "
                "Rerun the fusion before postprocessing."
            )
