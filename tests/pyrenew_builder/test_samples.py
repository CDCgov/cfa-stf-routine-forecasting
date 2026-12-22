"""Predictive-count export, trajectory identity, and publication compatibility."""

from datetime import date

import numpy as np
import polars as pl
import pytest
import xarray as xr
from polars.testing import assert_frame_equal

from cfa.stf.routine.pyrenew_builder import (
    InvalidPredictiveCountsError,
    format_samples,
    write_samples,
)
from cfa.stf.routine.utils.data_utils import aggregate_long_to_epiweekly
from cfa.stf.routine.utils.forecast_plots import summarize_intervals
from cfa.stf.routine.utils.postprocess_model_fit import samples_to_hubverse
from cfa.stf.routine.utils.prop_utils import validate_forecast_date_coverage


@pytest.fixture
def results():
    """Two chains with distinct counts, daily ED, and complete hospital weeks."""
    sites = {}
    for site, dim, dates in (
        (
            "ed_obs",
            "date",
            np.arange("2024-12-01", "2024-12-18", dtype="datetime64[D]"),
        ),
        (
            "hospital_obs",
            "hospital_period_end",
            np.array(["2024-12-07", "2024-12-14"], dtype="datetime64[D]"),
        ),
    ):
        shape = (2, 3, len(dates))
        counts = np.arange(np.prod(shape)).reshape(shape)
        sites[site] = xr.DataArray(
            counts,
            dims=("chain", "draw", dim),
            coords={
                "chain": [0, 1],
                "draw": [0, 1, 2],
                dim: dates,
                f"{site}__valid": (("chain", "draw", dim), np.ones(shape, dtype=bool)),
                f"{site}__used_in_likelihood": (dim, np.zeros(len(dates), dtype=bool)),
            },
        )
    sites["hospital_obs"] = sites["hospital_obs"].assign_coords(
        hospital_period_start=(
            "hospital_period_end",
            np.array(["2024-12-01", "2024-12-08"], dtype="datetime64[D]"),
        )
    )
    # Unrequested analysis sites and observations must never become sample rows.
    sites["ed_predicted"] = xr.full_like(sites["ed_obs"], -100)
    return xr.DataTree.from_dict(
        {
            "predictions": xr.Dataset(sites),
            "observed_data": xr.Dataset(
                {"ed_obs": ("date", [-999])},
                coords={"date": [np.datetime64("2024-12-01")]},
            ),
        }
    )


@pytest.mark.parametrize("observations", [("ed",), ("hospital",), ("ed", "hospital")])
def test_signal_values_and_trajectory_identity(results, observations):
    """Every output value maps back to its original chain, draw, and date."""
    original = results.copy(deep=True)
    samples = format_samples(
        results, observations=observations, location="CA", disease="flu"
    )
    assert samples.schema == {
        "date": pl.Date,
        "geo_value": pl.String,
        "disease": pl.String,
        "resolution": pl.String,
        ".variable": pl.String,
        ".value": pl.Float64,
        ".draw": pl.Int32,
        ".chain": pl.Int32,
        ".iteration": pl.Int32,
    }
    expected_rows = 0
    for name, variable, dim, resolution in (
        ("ed", "observed_ed_visits", "date", "daily"),
        (
            "hospital",
            "observed_hospital_admissions",
            "hospital_period_end",
            "epiweekly",
        ),
    ):
        rows = samples.filter(pl.col(".variable") == variable)
        if name not in observations:
            assert rows.is_empty()
            continue
        source = results["predictions"][f"{name}_obs"]
        expected_rows += source.size
        assert rows["resolution"].unique().to_list() == [resolution]
        for row in rows.iter_rows(named=True):
            chain, draw = row[".chain"] - 1, row[".iteration"] - 1
            assert row[".draw"] == chain * 3 + draw + 1
            assert (
                row[".value"]
                == source.sel(chain=chain, draw=draw, **{dim: str(row["date"])}).item()
            )
            assert row["geo_value"] == "CA"
            assert row["disease"] == "flu"
    assert samples.height == expected_rows
    assert (
        samples.unique(subset=[".variable", "date", ".draw"]).height == samples.height
    )
    xr.testing.assert_identical(results, original)


def test_dimension_order_does_not_change_trajectories(results):
    """Transpose by dimension name before flattening values."""
    expected = format_samples(
        results, observations=["ed"], location="CA", disease="flu"
    )
    results["predictions"]["ed_obs"] = results["predictions"]["ed_obs"].transpose(
        "date", "draw", "chain"
    )
    assert_frame_equal(
        expected,
        format_samples(results, observations=["ed"], location="CA", disease="flu"),
    )


def test_parquet_and_postprocessing_keep_history_and_complete_weeks(results, tmp_path):
    """Daily history supplies the first forecast week; hospital totals stay weekly."""
    samples = write_samples(
        results, tmp_path, observations=["ed", "hospital"], location="CA", disease="flu"
    )
    assert_frame_equal(pl.read_parquet(tmp_path / "samples.parquet"), samples)
    ed = samples.filter(pl.col("resolution") == "daily")
    hospital = samples.filter(pl.col("resolution") == "epiweekly")
    assert ed["date"].min() == date(2024, 12, 1)
    assert ed["date"].max() == date(2024, 12, 17)
    assert hospital["date"].max() == date(2024, 12, 14)
    weekly = aggregate_long_to_epiweekly(ed)
    assert weekly.height == 2 * 6  # The last partial week is not aggregated.
    origin, through = date(2024, 12, 11), date(2024, 12, 17)
    for frame in (ed, hospital, weekly):
        validate_forecast_date_coverage(frame, origin, through)
    for draw in range(1, 7):
        days = ed.filter(
            (pl.col(".draw") == draw)
            & pl.col("date").is_between(date(2024, 12, 8), date(2024, 12, 14))
        )
        week = weekly.filter(
            (pl.col(".draw") == draw) & (pl.col("date") == date(2024, 12, 14))
        )
        assert week[".value"].item() == days[".value"].sum()
    intervals = summarize_intervals(samples)
    assert intervals.height == (17 + 2) * 3
    assert intervals[".value"].is_finite().all()
    hub = samples_to_hubverse(samples, "pyrenew_he", origin)
    assert hub.height == samples.height
    assert hub["output_type_id"].to_list() == samples[".draw"].to_list()
    assert hub["target_end_date"].dtype == pl.Date
    assert set(hub["target"]) == {"inc flu ed visits", "wk inc flu hosp"}
    assert hub["horizon"].min() < 0


@pytest.mark.parametrize("bad_value", ["mask", float("nan"), float("inf"), -1, 0.5])
@pytest.mark.parametrize("existing_file", [False, True])
def test_one_invalid_cell_rejects_whole_export(
    results, tmp_path, bad_value, existing_file
):
    """One bad cell in the second signal cannot leave a partial or replaced file."""
    counts = results["predictions"]["hospital_obs"].astype(float)
    if bad_value == "mask":
        counts.coords["hospital_obs__valid"].values[1, 2, 0] = False
    else:
        counts.values[1, 2, 0] = bad_value
    results["predictions"]["hospital_obs"] = counts
    directory = tmp_path / "output"
    path = directory / "samples.parquet"
    if existing_file:
        directory.mkdir()
        path.write_bytes(b"previous file")
    with pytest.raises(InvalidPredictiveCountsError) as error:
        write_samples(
            results,
            directory,
            observations=["ed", "hospital"],
            location="CA",
            disease="flu",
        )
    message = str(error.value)
    for detail in (
        "hospital_obs",
        "CA",
        "flu",
        "1 invalid",
        "2024-12-07",
        ".chain=2",
        ".iteration=3",
        ".draw=6",
    ):
        assert detail in message
    if existing_file:
        assert path.read_bytes() == b"previous file"
    else:
        assert not directory.exists()


@pytest.mark.parametrize("observations", [[], ["wastewater"], "ed"])
def test_invalid_signal_request(results, observations):
    """Require an explicit supported set of expected signals."""
    with pytest.raises(ValueError, match="observations"):
        format_samples(results, observations=observations, location="CA", disease="flu")


def test_missing_expected_site_is_not_silently_omitted(results):
    """An HE request cannot silently export only E, or substitute hospital means."""
    del results["predictions"]["hospital_obs"]
    with pytest.raises(ValueError, match="Missing expected.*hospital_obs"):
        format_samples(
            results, observations=["ed", "hospital"], location="CA", disease="flu"
        )


def test_requires_predictions_group(results):
    """Original observations cannot substitute for predictive counts."""
    del results["predictions"]
    with pytest.raises(ValueError, match="predictions group"):
        format_samples(results, observations=["ed"], location="CA", disease="flu")


@pytest.mark.parametrize(
    "change, message",
    [
        ("mask", "validity coordinate"),
        ("chain", "zero-based"),
        ("dimension", "dimensions"),
        ("dates", "unique, increasing"),
    ],
)
def test_malformed_coordinates_fail(results, change, message):
    """Missing metadata and altered sampling axes must not silently change identity."""
    predictions = results["predictions"].to_dataset()
    if change == "mask":
        predictions = predictions.drop_vars("ed_obs__valid")
    elif change == "chain":
        predictions = predictions.assign_coords(chain=[0, 2])
    elif change == "dimension":
        predictions["ed_obs"] = predictions["ed_obs"].expand_dims(subpopulation=["CA"])
    else:
        predictions = predictions.assign_coords(date=predictions.date.values[::-1])
    results = xr.DataTree.from_dict({"predictions": predictions})
    with pytest.raises(ValueError, match=message):
        format_samples(results, observations=["ed"], location="CA", disease="flu")
