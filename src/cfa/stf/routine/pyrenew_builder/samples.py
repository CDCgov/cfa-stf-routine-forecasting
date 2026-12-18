"""Export PyRenew predictive counts as routine forecast samples."""

from collections.abc import Collection
from pathlib import Path

import numpy as np
import polars as pl
import xarray as xr
from cfa.stf.forecasttools import write_tabular

# Site, routine variable, time dimension, and routine resolution.
OBSERVATION_OUTPUTS = {
    "ed": ("ed_obs", "observed_ed_visits", "date", "daily"),
    "hospital": (
        "hospital_obs",
        "observed_hospital_admissions",
        "hospital_period_end",
        "epiweekly",
    ),
}


class InvalidPredictiveCountsError(ValueError):
    """Retained predictions contain invalid counts and cannot be exported."""


def _format_signal(
    counts: xr.DataArray,
    *,
    site: str,
    variable: str,
    time_dim: str,
    resolution: str,
    location: str,
    disease: str,
) -> pl.DataFrame:
    """Validate and flatten one signal without broadcasting other calendars."""
    dimensions = ("chain", "draw", time_dim)
    if set(counts.dims) != set(dimensions) or any(
        counts.sizes[dim] == 0 for dim in counts.dims
    ):
        raise ValueError(
            f"{site}: expected nonempty dimensions {dimensions}, got {counts.sizes}"
        )
    counts = counts.transpose(*dimensions)
    n_chains, n_draws, n_dates = counts.shape
    for dim in dimensions:
        if dim not in counts.coords or counts[dim].dims != (dim,):
            raise ValueError(f"{site}: missing one-dimensional coordinate {dim!r}")
    for dim in ("chain", "draw"):
        if not np.array_equal(counts[dim].values, np.arange(counts.sizes[dim])):
            raise ValueError(
                f"{site}: {dim} coordinates must be consecutive and zero-based; "
                "pass unpruned PyRenew predictions"
            )
    if n_chains * n_draws > np.iinfo(np.int32).max:
        raise ValueError(f"{site}: trajectory count exceeds routine Int32 draw IDs")

    dates = counts[time_dim].values
    if not np.issubdtype(dates.dtype, np.datetime64):
        raise ValueError(f"{site}: {time_dim} must contain datetime coordinates")
    days = dates.astype("datetime64[D]")
    if (
        np.isnat(days).any()
        or not np.array_equal(days, dates)
        or (np.diff(days) <= np.timedelta64(0, "D")).any()
    ):
        raise ValueError(
            f"{site}: dates must be unique, increasing, nonmissing calendar dates"
        )

    valid_name = f"{site}__valid"
    if valid_name not in counts.coords or set(counts[valid_name].dims) != set(
        dimensions
    ):
        raise ValueError(
            f"{site}: missing validity coordinate {valid_name!r} on {dimensions}"
        )
    valid = counts[valid_name].transpose(*dimensions).values
    if valid.dtype != np.bool_:
        raise ValueError(f"{site}: {valid_name} must contain boolean validity flags")
    values = counts.values
    if not np.issubdtype(values.dtype, np.number) or np.iscomplexobj(values):
        raise ValueError(f"{site}: predictive counts must be real numeric values")
    invalid = (
        ~valid | ~np.isfinite(values) | (values < 0) | (values != np.floor(values))
    )
    invalid_count = int(np.count_nonzero(invalid))
    if invalid_count:
        examples = []
        for flat_index in np.flatnonzero(invalid)[:5]:
            chain, draw, time = np.unravel_index(flat_index, values.shape)
            examples.append(
                f"date={days[time]}, .chain={chain + 1}, .iteration={draw + 1}, "
                f".draw={chain * n_draws + draw + 1}, "
                f"value={values[chain, draw, time]!r}, valid={valid[chain, draw, time]}"
            )
        raise InvalidPredictiveCountsError(
            f"{site} ({location}, {disease}): {invalid_count} invalid predictive count cells; "
            "counts must have true validity flags and finite, nonnegative, integral values. "
            f"Examples: {'; '.join(examples)}. No chains or draws were removed."
        )

    return pl.DataFrame(
        {
            "date": np.tile(days, n_chains * n_draws),
            "geo_value": location,
            "disease": disease,
            "resolution": resolution,
            ".variable": variable,
            ".value": values.reshape(-1),
            ".draw": np.repeat(np.arange(1, n_chains * n_draws + 1), n_dates),
            ".chain": np.repeat(np.arange(1, n_chains + 1), n_draws * n_dates),
            ".iteration": np.tile(
                np.repeat(np.arange(1, n_draws + 1), n_dates), n_chains
            ),
        },
        schema_overrides={
            "date": pl.Date,
            ".value": pl.Float64,
            ".draw": pl.Int32,
            ".chain": pl.Int32,
            ".iteration": pl.Int32,
        },
    )


def format_samples(
    results: xr.DataTree,
    *,
    observations: Collection[str],
    location: str,
    disease: str,
) -> pl.DataFrame:
    """Convert expected ED and/or hospital predictive counts to routine samples.

    Pass the unpruned DataTree from ``model.predict()`` and the expected model
    observation names (``ed``, ``hospital``, or both). Every expected count site
    must be present in ``predictions`` with its validity coordinate. Other sites
    and groups are ignored. Each signal is converted on its own calendar.

    All returned prediction dates are retained, including the fitting period.
    Hospital dates are period ends and values are already weekly totals. No
    aggregation, date padding, pruning, or resampling is performed.

    Chain and iteration IDs are one-based source indices. Global draw IDs are
    chain-major: ``chain_index * draws_per_chain + draw_index + 1``, shared across
    dates and signals. Iterations count retained draws, excluding warmup.

    Raises ValueError for missing sites or malformed coordinates, and
    InvalidPredictiveCountsError for any invalid retained count in any chain.
    """
    if isinstance(observations, (str, bytes)):
        raise ValueError("observations must be a collection of observation names")
    expected = set(observations)
    if not expected or expected - OBSERVATION_OUTPUTS.keys():
        raise ValueError("Expected observations must contain ed, hospital, or both")
    if "predictions" not in results.children:
        raise ValueError("Results must contain a predictions group")
    predictions = results["predictions"]
    missing = [
        OBSERVATION_OUTPUTS[name][0]
        for name in sorted(expected)
        if OBSERVATION_OUTPUTS[name][0] not in predictions.data_vars
    ]
    if missing:
        raise ValueError(f"Missing expected predictive count sites: {missing}")

    frames = []
    for name, (site, variable, time_dim, resolution) in OBSERVATION_OUTPUTS.items():
        if name in expected:
            frames.append(
                _format_signal(
                    predictions[site],
                    site=site,
                    variable=variable,
                    time_dim=time_dim,
                    resolution=resolution,
                    location=location,
                    disease=disease,
                )
            )
    return pl.concat(frames)


def write_samples(
    results: xr.DataTree,
    output_dir: Path | str,
    *,
    observations: Collection[str],
    location: str,
    disease: str,
) -> pl.DataFrame:
    """Validate all expected signals, write samples.parquet, and return its table.

    Validation finishes before creating the directory or writing the file. An
    invalid result leaves any existing file untouched. Publication completion
    markers and other artifacts belong to the calling forecast pipeline.
    """
    samples = format_samples(
        results, observations=observations, location=location, disease=disease
    )
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    write_tabular(samples, directory / "samples.parquet")
    return samples
