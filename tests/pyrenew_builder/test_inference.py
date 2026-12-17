"""Exercise actual NUTS fitting and labeled ArviZ results for each model."""

from datetime import date, timedelta
from unittest.mock import Mock

import numpy as np
import polars as pl
import pytest
import xarray as xr
from jax import random
from polars.testing import assert_frame_equal
from pyrenew.modeldata import PredictionData

from cfa.stf.routine.pyrenew_builder import (
    fit_and_predict,
    format_samples,
    prepare_data,
    write_samples,
)


@pytest.mark.parametrize(
    "selections",
    [
        {},
        {"posterior_sites": [], "prediction_sites": ["ed_obs"]},
        {"posterior_sites": ("latent_infections",), "prediction_sites": []},
    ],
)
def test_site_selection_forwarding(selections):
    """Defaults and explicit selections reach predict without changing fit arguments."""
    model, data = Mock(), Mock()
    data.model_kwargs = {"population_size": 100_000}
    end = date(2024, 12, 28)
    result = fit_and_predict(model, data, end_date=end, seed=42, **selections)
    model.run.assert_called_once()
    model.predict.assert_called_once()
    assert model.predict.call_args.args == (data,)
    arguments = model.predict.call_args.kwargs
    assert arguments["posterior_sites"] is selections.get("posterior_sites")
    assert arguments["prediction_sites"] is selections.get("prediction_sites")
    assert arguments["end_date"] == end
    fit_key, prediction_key = random.split(random.key(42))
    np.testing.assert_array_equal(
        random.key_data(arguments["rng_key"]), random.key_data(prediction_key)
    )
    fit_arguments = model.run.call_args.kwargs
    np.testing.assert_array_equal(
        random.key_data(fit_arguments.pop("rng_key")), random.key_data(fit_key)
    )
    assert fit_arguments == {
        "num_warmup": 1000,
        "num_samples": 1000,
        "nuts_args": None,
        "mcmc_args": None,
        "population_size": 100_000,
    }
    assert result.results is model.predict.return_value
    assert result.prediction is data.prepare_prediction.return_value


@pytest.mark.model_integration
def test_fit_and_date_labeled_forecasts(model, surveillance, monkeypatch, tmp_path):
    # Keep the last two supplied ED counts visible but exclude them from fitting.
    cutoffs = {"ed": date(2024, 12, 10)} if "ed" in model.observations else None
    data = prepare_data(
        model, surveillance, location="CA", reporting_cutoff_dates=cutoffs
    )
    end = date(2024, 12, 28)
    result = fit_and_predict(
        model,
        data,
        end_date=end,
        num_warmup=5,
        num_samples=3,
        seed=42,
        nuts_args={"max_tree_depth": 2},
        mcmc_args={
            "num_chains": 2,
            "chain_method": "sequential",
            "progress_bar": False,
        },
        posterior_sites=[],
        prediction_sites=[
            f"{process.name}_obs" for process in model.observations.values()
        ],
    )
    selected = result.results
    assert not selected["posterior"].data_vars
    assert dict(selected["posterior"].sizes) == {"chain": 2, "draw": 3}
    assert set(selected["predictions"].data_vars) == {
        f"{name}_obs" for name in model.observations
    }
    # Reusing the same key proves selection changes export, not sampled counts.
    _, prediction_key = random.split(random.key(42))
    results = model.predict(data, rng_key=prediction_key, end_date=end)
    for group in ("sample_stats", "observed_data"):
        # ArviZ's created_at attribute changes on each diagnostics export.
        xr.testing.assert_equal(
            selected[group].to_dataset(), results[group].to_dataset()
        )
    for name in model.observations:
        np.testing.assert_array_equal(
            selected["predictions"][f"{name}_obs"],
            results["predictions"][f"{name}_obs"],
        )
    samples = write_samples(
        selected,
        tmp_path,
        observations=model.observations.keys(),
        location="CA",
        disease="flu",
    )
    assert_frame_equal(pl.read_parquet(tmp_path / "samples.parquet"), samples)
    assert_frame_equal(
        samples,
        format_samples(
            results,
            observations=model.observations.keys(),
            location="CA",
            disease="flu",
        ),
    )
    assert set(samples[".draw"]) == set(range(1, 7))
    assert isinstance(result.prediction, PredictionData)
    assert result.prediction.end_date == end
    assert isinstance(results, xr.DataTree)
    assert set(results.children) == {
        "posterior",
        "predictions",
        "observed_data",
        "sample_stats",
    }
    for group in ("posterior", "predictions", "sample_stats"):
        assert results[group].sizes["chain"] == 2
        assert results[group].sizes["draw"] == 3

    posterior = results["posterior"]["latent_infections"]
    predictions = results["predictions"]["latent_infections"]
    assert posterior.dims == predictions.dims == ("chain", "draw", "date")
    assert posterior.date.values[0] == np.datetime64(data.training_start)
    assert posterior.date.values[-1] == np.datetime64(data.training_end)
    assert predictions.date.values[0] == np.datetime64(data.training_start)
    assert predictions.date.values[-1] == np.datetime64(end)
    assert np.isfinite(predictions.values).all()
    assert (predictions.values >= 0).all()
    assert results["predictions"][
        "latent_infections_by_subpop"
    ].subpopulation.values.tolist() == ["CA"]
    # Labeling must preserve chain order and remove only initialization history.
    raw = model.mcmc.get_samples(group_by_chain=True)["latent_infections"]
    np.testing.assert_array_equal(
        posterior.values, raw[..., model.latent.n_initialization_points :]
    )
    np.testing.assert_array_equal(
        results["sample_stats"]["diverging"].values,
        model.mcmc.get_extra_fields(group_by_chain=True)["diverging"],
    )

    for name, process in model.observations.items():
        counts = results["predictions"][f"{process.name}_obs"]
        means = results["predictions"][f"{process.name}_predicted"]
        assert counts.attrs["quantity"] == "posterior_predictive"
        assert means.attrs["quantity"] == "expected"
        assert counts.attrs["observation"] == name
        assert np.isfinite(means.values).all()
        assert np.isfinite(counts.values).all()
        assert (counts.values >= 0).all()
        assert (counts.values == np.floor(counts.values)).all()
        time_dim = "hospital_period_end" if name == "hospital" else "date"
        future = counts.sel(
            {time_dim: slice(str(data.training_end + timedelta(days=1)), str(end))}
        )
        assert counts[time_dim].values[0] >= np.datetime64(data.training_start)
        if name == "hospital":
            np.testing.assert_array_equal(
                future.hospital_period_end.values,
                np.array(["2024-12-21", "2024-12-28"], dtype="datetime64[D]"),
            )
            np.testing.assert_array_equal(
                future.hospital_period_start.values,
                np.array(["2024-12-15", "2024-12-22"], dtype="datetime64[D]"),
            )
            np.testing.assert_array_equal(
                results["observed_data"][f"{process.name}_obs"].values, [20, 25]
            )
        else:
            assert future.sizes["date"] == (end - data.training_end).days
            observed = results["observed_data"][f"{process.name}_obs"]
            assert observed.attrs["quantity"] == "observed"
            assert observed.sel(date="2024-12-02").item() == 0
            assert np.isnan(observed.sel(date="2024-12-04").item())
            used = observed.coords[f"{process.name}_obs__used_in_likelihood"]
            assert not used.sel(date="2024-12-04").item()
            assert used.sel(date="2024-12-10").item()
            assert observed.sel(date="2024-12-11").item() == 9
            assert observed.sel(date="2024-12-12").item() == 8
            assert not used.sel(date="2024-12-11").item()
            assert not used.sel(date="2024-12-12").item()

    def unexpected_execution(*args, **kwargs):
        pytest.fail("Labeling stored samples must not fit or predict")

    # The notebook can inspect the fitted samples without another model run.
    posterior_predictive = model.posterior_predictive
    monkeypatch.setattr(model, "run", unexpected_execution)
    monkeypatch.setattr(model, "posterior_predictive", unexpected_execution)
    fitted = model.to_datatree(data)
    assert "predictions" not in fitted.children
    xr.testing.assert_identical(
        fitted["posterior"].to_dataset(), results["posterior"].to_dataset()
    )

    # A later output request extends predictions without changing the fitted dates.
    monkeypatch.setattr(model, "posterior_predictive", posterior_predictive)
    extended_results = model.predict(
        data,
        rng_key=random.key(43),
        end_date=end + timedelta(days=7),
    )
    assert extended_results["predictions"]["latent_infections"].date.values[
        -1
    ] == np.datetime64(end + timedelta(days=7))
    xr.testing.assert_identical(
        fitted["posterior"].to_dataset(), extended_results["posterior"].to_dataset()
    )
