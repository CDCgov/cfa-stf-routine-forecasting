"""Exercise actual NUTS fitting and dated forecasts for each candidate model."""

from datetime import date

import numpy as np
import polars as pl
import pytest

from cfa.stf.routine.pyrenew_builder import fit_and_predict, prepare_data


@pytest.mark.model_integration
def test_fit_and_date_labeled_forecasts(model, surveillance):
    data = prepare_data(model, surveillance, location="CA")
    result = fit_and_predict(
        model,
        data,
        population_size=surveillance.loc_pop,
        end_date=date(2024, 12, 28),
        num_warmup=5,
        num_samples=3,
        seed=42,
        nuts_args={"max_tree_depth": 2},
        mcmc_args={"num_chains": 1, "progress_bar": False},
    )
    samples = result.samples
    assert samples["draw"].unique().sort().to_list() == [0, 1, 2]
    assert set(samples["quantity"]) == {"expected", "posterior_predictive"}
    assert set(samples["observation"]) == set(model.observations)
    assert set(samples["population"]) == {"CA"}
    assert np.isfinite(samples["value"].to_numpy()).all()
    counts = samples.filter(pl.col("quantity") == "posterior_predictive")[
        "value"
    ].to_numpy()
    assert (counts >= 0).all() and (counts == np.floor(counts)).all()
    assert samples["period_start"].min() >= data.training_start
    assert samples["period_end"].max() == date(2024, 12, 28)
    future = samples.filter(
        (pl.col("draw") == 0)
        & (pl.col("quantity") == "posterior_predictive")
        & (pl.col("period_end") > data.training_end)
    )
    if "hospital" in model.observations:
        hospital = future.filter(pl.col("observation") == "hospital")
        assert hospital["period_end"].to_list() == [
            date(2024, 12, 21),
            date(2024, 12, 28),
        ]
        assert hospital["period_start"].to_list() == [
            date(2024, 12, 15),
            date(2024, 12, 22),
        ]
    if "ed" in model.observations:
        ed = future.filter(pl.col("observation") == "ed")
        assert ed.height == (date(2024, 12, 28) - data.training_end).days
        assert ed["period_start"].equals(ed["period_end"])
    assert len(model.mcmc.get_extra_fields()["diverging"]) == 3
