"""Utilities for creating and appending disease proportion data."""

import datetime as dt
from pathlib import Path

import polars as pl
import polars.selectors as cs
from cfa.stf.forecasttools import (
    append_prop_data,
    augment_samples_with_observations,
    ceiling_mmwr_epiweek,
    create_proportions,
    write_tabular,
)

from cfa.stf.routine.utils.data_utils import aggregate_long_to_epiweekly


class InvalidFusionSamplesError(ValueError):
    """A fusion contains missing or nonfinite sample proportions."""


SAMPLE_KEYS = ["date", "geo_value", "disease", "resolution", ".draw"]


def _sample_draws(samples: pl.DataFrame, label: str) -> set[int]:
    """Validate trajectory identifiers before augmentation, aggregation, or joins."""
    if samples.is_empty() or set(SAMPLE_KEYS) - set(samples.columns):
        raise ValueError(f"{label}: expected nonempty samples with keys {SAMPLE_KEYS}")
    if not samples.schema[".draw"].is_integer():
        raise ValueError(f"{label}: draw IDs must be integers")
    if samples.select(pl.any_horizontal(pl.col(SAMPLE_KEYS).is_null()).any()).item():
        raise ValueError(f"{label}: sample identifiers must not be null")
    if samples.schema["date"] != pl.Date:
        raise ValueError(f"{label}: sample dates must have Date type")
    if samples.select(SAMPLE_KEYS).is_duplicated().any():
        raise ValueError(f"{label}: duplicate sample keys")
    if samples.select("geo_value", "disease", "resolution").unique().height != 1:
        raise ValueError(f"{label}: expected one location, disease, and resolution")
    return set(samples[".draw"])


def _require_matching_draws(numerator: set[int], other: set[int]) -> None:
    if numerator != other:
        raise ValueError(
            "Fusion draw IDs differ: "
            f"numerator has {len(numerator)}, other has {len(other)}; "
            f"numerator-only examples={sorted(numerator - other)[:5]}, "
            f"other-only examples={sorted(other - numerator)[:5]}. "
            "Configure compatible retained draws; fusion does not resample."
        )


def validate_forecast_date_coverage(
    samples: pl.DataFrame, origin: dt.date, through: dt.date
) -> None:
    """Require every draw to contain all forecast dates at its output resolution."""
    resolutions = samples["resolution"].unique().to_list()
    if len(resolutions) != 1 or resolutions[0] not in ("daily", "epiweekly"):
        raise ValueError("Expected one daily or epiweekly fusion resolution")
    weekly = resolutions[0] == "epiweekly"
    start = ceiling_mmwr_epiweek(origin) if weekly else origin
    if through < start:
        raise ValueError("Forecast horizon precedes the first required forecast date")
    required = set(
        pl.date_range(start, through, interval="1w" if weekly else "1d", eager=True)
    )
    groups = samples.partition_by(".draw") if ".draw" in samples.columns else [samples]
    if not groups or any(not required <= set(group["date"]) for group in groups):
        raise ValueError("Fusion samples do not cover the required forecast dates")


def create_prop_fusion(
    *,
    numerator_dir: Path,
    other_dir: Path,
    destination_dir: Path,
    num_var_name: str = "observed_ed_visits",
    other_var_name: str = "other_ed_visits",
    prop_var_name: str = "prop_disease_ed_visits",
    augment_num_with_obs: bool = False,
    augment_other_with_obs: bool = True,
    aggregate_num: bool = False,
    aggregate_other: bool = False,
    forecast_date: dt.date | None = None,
    forecast_through: dt.date | None = None,
) -> pl.DataFrame:
    """Validate and save proportions with identical trajectory IDs in both inputs.

    Publication callers supply both forecast bounds. Without bounds, standalone
    callers retain the intersection of historical calendars, checking that every
    paired date contains every draw. Inputs are never pruned or resampled.
    """
    if (forecast_date is None) != (forecast_through is None):
        raise ValueError("Supply both forecast_date and forecast_through")

    def read_model_output(
        model_dir: Path, var_name: str, filename: str
    ) -> pl.DataFrame:
        path = model_dir / filename
        if path.suffix == ".parquet":
            rows = pl.scan_parquet(path).with_columns(
                cs.datetime(time_zone=None).dt.convert_time_zone("UTC")
            )
        else:
            rows = pl.scan_csv(
                path, separator="\t", try_parse_dates=True, null_values="NA"
            )
        data = (
            rows.filter(pl.col(".variable") == var_name)
            .drop(".variable", ".chain", ".iteration", strict=False)
            .rename({".value": var_name})
            .collect()
        )
        populated_columns = [
            column
            for column in data.columns
            if data.get_column(column).null_count() < data.height
        ]
        return data[populated_columns]

    num_samples = read_model_output(numerator_dir, num_var_name, "samples.parquet")
    other_samples = read_model_output(other_dir, other_var_name, "samples.parquet")
    num_data = read_model_output(numerator_dir, num_var_name, "data/combined_data.tsv")
    other_data = read_model_output(other_dir, other_var_name, "data/combined_data.tsv")

    expected_draws = _sample_draws(num_samples, "numerator")
    _require_matching_draws(expected_draws, _sample_draws(other_samples, "other"))
    if num_samples.select("geo_value", "disease").row(0) != other_samples.select(
        "geo_value", "disease"
    ).row(0):
        raise ValueError("Fusion input locations or diseases differ")

    if augment_num_with_obs:
        num_samples = augment_samples_with_observations(num_samples, num_data)
    if augment_other_with_obs:
        other_samples = augment_samples_with_observations(other_samples, other_data)
    if aggregate_num:
        num_samples = aggregate_long_to_epiweekly(num_samples, value_col=num_var_name)
        num_data = aggregate_long_to_epiweekly(num_data, value_col=num_var_name)
    if aggregate_other:
        other_samples = aggregate_long_to_epiweekly(
            other_samples, value_col=other_var_name
        )
        other_data = aggregate_long_to_epiweekly(other_data, value_col=other_var_name)

    num_resolutions = set(num_samples["resolution"].unique())
    other_resolutions = set(other_samples["resolution"].unique())
    if num_resolutions != other_resolutions:
        raise ValueError("Fusion input resolutions differ")
    if "date" not in num_samples.columns or "date" not in other_samples.columns:
        raise ValueError("Each fusion input must contain sample dates")

    for label, frame in (("numerator", num_samples), ("other", other_samples)):
        _require_matching_draws(expected_draws, _sample_draws(frame, label))
        if forecast_date is not None and forecast_through is not None:
            validate_forecast_date_coverage(frame, forecast_date, forecast_through)
    # Different fitted histories are allowed. Every shared date must nevertheless
    # contain every trajectory, so an inner join cannot silently drop a draw.
    shared_dates = (
        num_samples.select("date")
        .unique()
        .join(other_samples.select("date").unique(), on="date", how="inner")
    )
    if shared_dates.is_empty():
        raise ValueError("Fusion inputs have no shared sample dates")
    for label, frame in (("numerator", num_samples), ("other", other_samples)):
        incomplete = (
            frame.join(shared_dates, on="date", how="semi")
            .group_by("date")
            .len()
            .filter(pl.col("len") != len(expected_draws))
        )
        if not incomplete.is_empty():
            raise ValueError(f"{label}: incomplete trajectories on shared sample dates")

    prop_samples = (
        create_proportions(
            numerator_df=num_samples.select(*SAMPLE_KEYS, num_var_name),
            other_df=other_samples.select(*SAMPLE_KEYS, other_var_name),
            num_val_col=num_var_name,
            other_val_col=other_var_name,
            prop_var=prop_var_name,
        )
        .lazy()
        .sort("date", ".draw")
    )
    invalid_samples = prop_samples.filter(
        pl.col(".value").is_null() | ~pl.col(".value").is_finite()
    ).select(
        invalid_count=pl.len(),
        examples=pl.struct(pl.all()).head(5).implode(),
    )
    samples, invalid = pl.collect_all([prop_samples, invalid_samples])
    _require_matching_draws(expected_draws, _sample_draws(samples, "fusion"))
    if forecast_date is not None and forecast_through is not None:
        validate_forecast_date_coverage(samples, forecast_date, forecast_through)
    invalid_count, examples = invalid.row(0)
    if invalid_count:
        raise InvalidFusionSamplesError(
            "Fusion output contains missing or nonfinite proportions: "
            f"{invalid_count} invalid rows; "
            f"numerator={numerator_dir}, other={other_dir}; "
            f"examples={examples}. "
            "Check input counts for missing values and zero denominators."
        )
    prop_data = create_proportions(
        numerator_df=num_data,
        other_df=other_data,
        num_val_col=num_var_name,
        other_val_col=other_var_name,
        prop_var=prop_var_name,
    )

    data_dir = destination_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    write_tabular(samples, destination_dir / "samples.parquet")
    write_tabular(prop_data, data_dir / "combined_data.tsv")
    return samples


def append_prop_ed_data(
    data: pl.DataFrame,
    observed_var: str = "observed_ed_visits",
    other_var: str = "other_ed_visits",
    prop_var: str = "prop_disease_ed_visits",
) -> pl.DataFrame:
    """Append disease ED visit proportion rows when both inputs are available."""
    required_vars = {observed_var, other_var}
    available_vars = set(
        data.lazy().select(pl.col(".variable").unique()).collect().to_series()
    )
    missing_vars = required_vars - available_vars
    if missing_vars:
        missing_vars_text = ", ".join(sorted(missing_vars))
        raise ValueError(
            "Cannot append ED visit proportions from incomplete NSSP data; "
            f"missing variable(s): {missing_vars_text}"
        )

    return append_prop_data(
        data,
        observed_var=observed_var,
        other_var=other_var,
        prop_var=prop_var,
    )
