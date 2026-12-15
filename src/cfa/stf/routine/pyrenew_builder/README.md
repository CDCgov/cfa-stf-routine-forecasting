# PyRenew builder models

This package defines and runs the three selected models from the experiment scaffold's `pyrenew-builder` arm using PyRenew commit `aa7dfb96a0a804615cedadae18ce07833a849315` (`mem_939_data_submodule`).

  | Constructor      | Scaffold model                                   | Rt                                         | Ascertainment                                      |
  | ---------------- | ------------------------------------------------ | ------------------------------------------ | -------------------------------------------------- |
  | `build_he_model` | `he_rtweekly_rw_joint_hdelay_hlookback_state.py` | Weekly random walk, state parameterization | Joint H/ED baseline, weekly AR1 variation for both |
  | `build_h_model`  | `h_rtweekly_rw_hdelay_hlookback_state.py`        | Weekly random walk, state parameterization | Constant hospital rate                             |
  | `build_e_model`  | `e_rtdaily_rw_timevary_state.py`                 | Daily random walk, state parameterization  | Weekly AR1 ED variation                            |

The priors and model structure are retained in the named model modules.
All three use population infections with infection feedback.
H/HE observe weekly NHSN admissions; E/HE observe daily NSSP disease ED visits with weekday effects and reporting adjustment.
Other ED visits do not enter these models.

## PMFs and hospital helpers

`load_pmfs` uses the former routine HEW PMF rules: NNH generation intervals and infection-to-admission delays are selected by disease and forecast date.
Set the delay's zero-day mass to zero and renormalize; this supplies both the fixed ED delay and the hospital reference distribution.
NSSP reporting delays are selected by location, disease, and forecast date, with `reference_date=forecast_date`.
H does not fetch an unused reporting PMF.
Constructors also accept explicit PMF arrays, allowing execution against saved inputs without data-service access.

`models/hospital.py` ports the scaffold's `hew_hacks` helpers.
H/HE fit a lognormal reference to the positive-delay bins, infer offsets in its location and log scale, and use twice the reference PMF's support length.
Their explicit initialization lookback is `inferred_delay_pmf_size + 5`, six days longer than the default `size - 1`.
The builder takes the maximum of this and the other lookbacks.
These helpers remain necessary to preserve the evaluated models; `modeldata` handles calendar alignment, not these modeling choices.

## Fit and predict

For an existing `ForecastRun` with daily NSSP and/or epiweekly NHSN inputs:

```python
from cfa.stf.routine.pyrenew_builder import (
    build_he_model,
    fit_and_predict,
    load_pmfs,
    prepare_data,
)

model = build_he_model(
    **load_pmfs(
        variant="he",
        disease=run.disease,
        location=run.loc,
        forecast_date=run.forecast_date,
    )
)
data = prepare_data(model, run.surveillance, location=run.loc)
result = fit_and_predict(
    model,
    data,
    end_date=run.forecast_through,
    num_warmup=1000,
    num_samples=1000,
    seed=42,
    mcmc_args={"num_chains": 4, "chain_method": "sequential"},
)
result.model.print_summary()
results = result.results  # xarray.DataTree with ArviZ groups
results["sample_stats"]  # available diagnostics, including divergence indicators
infections = results["predictions"]["latent_infections"]
interval = infections.quantile([0.05, 0.5, 0.95], dim=("chain", "draw"))
```

For H or E, use the matching constructor and `variant="h"` or `variant="e"`.
`load_surveillance_inputs` in `routine.data.data_access` can supply the inputs directly: request `{"nhsn"}` for H, `{"nssp"}` for E, and both for HE, with daily NSSP resolution.
Apply the disease and training-window filters before preparation.
When configuring parallel chains, provide enough JAX devices before importing JAX.

`prepare_data` creates `ObservationData` and calls `prepare_model_data` with `surveillance.loc_pop`.
The resulting `ModelData` retains population size and includes it in fitting and predictive `model_kwargs`; do not pass it separately to inference.
It does not calculate array offsets or pad observation vectors.
Hospital dates are Saturday period ends.
By default, NSSP's reporting cutoff is its selected version date minus one day, preserving the former reporting-age convention.
Supply an explicit per-signal reporting reference date with `reporting_cutoff_dates`, keyed by model observation name:

```python
from datetime import timedelta

data = prepare_data(
    model,
    surveillance,
    location=location,
    reporting_cutoff_dates={"ed": forecast_date - timedelta(days=1)},
)
```

Overrides do not change the selected data vintage or mutate the supplied surveillance inputs.
Only processes with reporting-delay adjustment accept a reporting cutoff; the selected H/HE hospital process has no such adjustment, so a `"hospital"` cutoff raises an error.
On the cutoff date, the ED reporting proportion is `reporting_delay_pmf[0]`; the date can still contribute to fitting.
Later ED observations are excluded from the likelihood but remain visible in `aligned_observations` and still determine the training bounds.
To remove a suspect observation on or before the reporting cutoff, apply a review exclusion or filter its input row before preparation.
Reporting cutoffs are distinct from the last observation date to retain.
Signed reporting offsets are handled upstream without adding zeros to the reporting PMF.

The training window spans the earliest supplied period start through the latest period end of the selected signals.
Null values retain their dates but contribute no likelihood.
Absent daily rows become missing cells in the fitting calendar.
Inspect `data.aligned_observations` to see which cells enter the likelihood.

## Inspect a fit before forecasting

For interactive work, use the PyRenew methods directly, as in [`test_builder_models.ipynb`](../../../../../test_builder_models.ipynb):

```python
from datetime import timedelta

from jax import random

fit_key, prediction_key = random.split(random.key(42))
model.run(
    num_warmup=500,
    num_samples=500,
    rng_key=fit_key,
    **data.model_kwargs,
)
output = data.for_output()
fitted_results = output.to_datatree(posterior=model.mcmc)
fitted_results["posterior"]["latent_infections"]
fitted_results["sample_stats"]

# This can be repeated with a different horizon without refitting.
prediction = data.for_output(end_date=run.forecast_through)
predictive_samples = model.posterior_predictive(
    rng_key=prediction_key,
    numpyro_predictive_args={"return_sites": prediction.return_sites},
    **prediction.model_kwargs,
)
results = prediction.to_datatree(
    posterior=model.mcmc,
    predictions=predictive_samples,
)
forecast_start = data.training_end + timedelta(days=1)
forecast = results["predictions"]["latent_infections"].sel(
    date=slice(str(forecast_start), str(run.forecast_through))
)
interval = forecast.quantile([0.05, 0.5, 0.95], dim=("chain", "draw"))
```

`ModelData.for_output()` returns `ModelOutputData`: prepared output coordinates, predictive arguments, and managed `return_sites`.
It does not sample.
`to_datatree()` labels stored samples; it does not run the model again.
With no prediction arrays supplied, the DataTree contains `posterior`, `observed_data`, and `sample_stats`.
Supplying predictive arrays adds `predictions`.
The convenience `fit_and_predict()` returns the same four groups as `result.results`.
`FitResult.samples` and the separate `population_size` inference argument have been replaced by these prepared-data and DataTree interfaces.

Sampling dimensions remain `chain` and `draw`.
Daily infections and ED outputs use `date`; weekly hospital counts use `hospital_period_end`, with an auxiliary `hospital_period_start` coordinate.
Subpopulation outputs retain named labels.
Use these coordinates for selection and plotting instead of reconstructing dates or indexing raw sample arrays.
Initialization history is omitted by default.
Weekly count forecasts include only complete Sunday–Saturday periods.
Posterior dates end at the fitting endpoint even when predictions extend later.

For these models, count output sites are `<process.name>_predicted` (conditional means) and `<process.name>_obs` (counts sampled with observation noise).
Their `quantity` attributes are `expected` and `posterior_predictive`, respectively.
The predictions group includes fitted-period targets as well as future dates; reporting adjustment is disabled for predictions.
Fitted posterior means retain the fitting reporting adjustment.
`observed_data` contains the original supplied counts, including missing and reporting-excluded values, with `<site>__used_in_likelihood` coordinates indicating which values contributed to fitting.
It is distinct from simulated counts.

The DataTree is an analysis result, not routine's `samples.parquet` schema.
Routine pipeline, Dagster, postprocessing, and Fable fusion integration remain subsequent work.

## Validation

Run unit tests with `uv run pytest tests/pyrenew_builder -m 'not model_integration'`.
Run all three small NUTS fits with `uv run pytest tests/pyrenew_builder/test_inference.py`.
The tiny fits use two sequential chains and check labeled posterior/prediction dates, observations and fitting masks, diagnostics, and extension without refitting.
They check execution and output integrity, not convergence or forecast skill.
