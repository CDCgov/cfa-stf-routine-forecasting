"""Exercise actual NUTS fitting and labeled ArviZ results for each model."""

from datetime import date, timedelta

import numpy as np
import pytest
import xarray as xr
from jax import random
from pyrenew.modeldata import PredictionData

from cfa.stf.routine.pyrenew_builder import fit_and_predict, prepare_data


@pytest.mark.model_integration
def test_fit_and_date_labeled_forecasts(model, surveillance, monkeypatch):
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
    )
    results = result.results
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
