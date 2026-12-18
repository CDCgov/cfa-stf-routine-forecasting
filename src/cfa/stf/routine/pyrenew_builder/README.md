# PyRenew builder models

This package defines and runs the three selected models from the experiment scaffold's `pyrenew-builder` arm using PyRenew from `main`, locked in `uv.lock` to commit `cf9ee23992a9c1d0d513d214e1756ad475641790`.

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

For interactive work, use the PyRenew methods directly to inspect the fitted samples before generating forecasts:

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
fitted_results = model.to_datatree(data)
fitted_results["posterior"]["latent_infections"]
fitted_results["sample_stats"]

# This can be repeated with a different horizon without refitting.
results = model.predict(
    data,
    rng_key=prediction_key,
    end_date=run.forecast_through,
)
forecast_start = data.training_end + timedelta(days=1)
forecast = results["predictions"]["latent_infections"].sel(
    date=slice(str(forecast_start), str(run.forecast_through))
)
interval = forecast.quantile([0.05, 0.5, 0.95], dim=("chain", "draw"))
```

`model.to_datatree(data)` labels stored samples without running the model again, returning `posterior`, `observed_data`, and `sample_stats`.
`model.predict(data, rng_key=..., end_date=...)` generates predictions from the retained fit and returns those groups plus `predictions`.
Both methods accept `posterior_sites` to select fitted sites for export; `predict` also accepts `prediction_sites`.
Site selection affects exported results, not sampling.
Use `data.prepare_prediction(end_date=...)` to inspect targets without sampling: its `PredictionData` contains output coordinates, predictive arguments, and managed `return_sites`.
The convenience `fit_and_predict()` returns the same four groups as `result.results`.
Its `result.prediction` retains the prepared `PredictionData` for inspection.
It forwards `posterior_sites` and `prediction_sites` to `model.predict()`.
Both default to `None` (all available sites); an empty sequence exports no sites in that group.
Diagnostics and original observations remain available regardless of these selections.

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

## Export routine samples

For routine count publication, explicitly select noisy count sites and omit posterior variables:

```python
from cfa.stf.routine.pyrenew_builder import write_samples

result = fit_and_predict(
    model,
    data,
    end_date=run.forecast_through,
    seed=42,
    posterior_sites=[],
    prediction_sites=[f"{process.name}_obs" for process in model.observations.values()],
)
samples = write_samples(
    result.results,
    run.model_dir,
    observations=model.observations.keys(),
    location=run.loc,
    disease=run.disease,
)
```

`write_samples()` writes `samples.parquet` and returns its Polars DataFrame.
Use `format_samples()` with the same keyword arguments to obtain the table without writing a file.
The expected observations must be `ed`, `hospital`, or both; a missing expected count site raises an error.
Additional analysis sites can be selected for the DataTree but are not included in the sample table.

  | Prediction site | Routine variable               | Date coordinate       | Resolution  |
  | --------------- | ------------------------------ | --------------------- | ----------- |
  | `ed_obs`        | `observed_ed_visits`           | `date`                | `daily`     |
  | `hospital_obs`  | `observed_hospital_admissions` | `hospital_period_end` | `epiweekly` |

Each signal is converted separately to avoid broadcasting its calendar against the other signal.
The table contains `date` (`Date`), `geo_value`, `disease`, `resolution`, `.variable`, `.value` (`Float64`), and `.draw`, `.chain`, `.iteration` (`Int32`).
Auxiliary coordinates are not exported as columns.
Pass unpruned PyRenew results with their original zero-based chain and draw coordinates.
The table uses one-based chain and iteration IDs, where iteration is retained draw position, excluding warmup.
Global trajectory IDs are `chain_index * draws_per_chain + draw_index + 1`, shared across dates and both HE signals.

All returned fitting-period and future prediction dates are retained.
This preserves daily history needed for complete Sunday–Saturday ED aggregation.
Hospital counts are already weekly totals; no aggregation or date padding occurs.
For a midweek prediction endpoint, ED reaches that date and hospital output ends at the last complete Saturday.

Every retained count must have a true `<site>__valid` flag and be finite, nonnegative, and integral.
A finite count with a false validity flag is still invalid: PyRenew can sample placeholder values at masked positions.
`InvalidPredictiveCountsError` identifies the site, location, disease, invalid-cell count, and example dates and chain/draw IDs.
A single invalid cell in any chain rejects the entire export before the writer creates a directory or touches `samples.parquet`.
Missing input observations and likelihood-exclusion flags do not disqualify valid predictive counts.
No chain pruning or resampling is performed, and formatting does not apply convergence thresholds.

## Run the publication pipeline

`PyRenewPipeline` connects these helpers to the shared `ForecastPipeline` lifecycle.
Select `variant="h"`, `"e"`, or `"he"`; the output identities remain `pyrenew_h`, `pyrenew_e`, and `pyrenew_he`.
H loads NHSN, E loads daily NSSP, and HE loads both through the existing surveillance loader and freshness policy.
The pipeline passes `run.surveillance` directly to `prepare_data()` and predicts through `run.forecast_through`.

The module-level entrypoint is suitable for development scripts and later orchestration:

```python
from datetime import date
from pathlib import Path

from cfa.stf.routine.pyrenew_builder.forecast_pyrenew import main

forecast_date = date.today()
main(
    variant="he",
    disease="flu",
    loc="CA",
    forecast_date=forecast_date,
    output_dir=Path("test-output/pyrenew-builder") / f"{forecast_date}_forecasts",
    n_lookback_days=180,
    num_warmup=1000,
    num_samples=1000,
    seed=42,
    mcmc_args={"num_chains": 4, "chain_method": "sequential"},
)
```

These are example settings, not a diagnostic acceptance policy or production sampler configuration.
Sampler defaults match `fit_and_predict()`; pass JSON-serializable `nuts_args` and `mcmc_args` to override them.
The pipeline does not configure JAX devices.
Pass `reporting_cutoff_dates={"ed": ...}` to override ED's default selected NSSP version date minus one day.
`fail_on_stale_data=True` rejects stale releases before fitting; otherwise the shared loader logs a warning.

Each standalone call creates an execution directory under the supplied output directory.
An existing execution directory with `execution.json` can also be supplied, as orchestration does.
Model artifacts appear under `<execution>/CA/flu/pyrenew_he/` in this example:

- `metadata.json`: shared forecast identity, allowed-window configuration, and retained row-date bounds.
- `data/combined_data.tsv`: retained observations used by shared plots and fusion.
- `data/surveillance.json`: selected version dates, freshness assessments, source resolutions, NHSN preliminary/final selection, population, and allowed training bounds.
- `data/aligned_observations.parquet`: PyRenew's prepared observation periods, missing values, and likelihood-participation flags.
- `model_config.json`: constructor identity, installed PyRenew version/source, resolved PMF arrays and vintage, reporting cutoffs, inferred fitting calendar, sampler arguments and seed, output selection, and realized chain/draw counts.
- `samples.parquet`, `ci.parquet`, `figures/*.pdf`, and `hubverse_table.parquet`: shared publication outputs.
- `_COMPLETE`: written only after all publication steps succeed.

The allowed training window, retained row dates, inferred fitting calendar, reporting cutoffs, and prediction endpoint remain distinct.
For example, a Saturday NHSN observation represents a period beginning the preceding Sunday, so PyRenew's calendar can begin before the earliest retained row date.
Reporting-excluded and missing-valued observation dates continue to determine the fitting calendar.

Builder execution neither reads nor creates `data_for_model_fit.json`.
The shared serializer retains its existing legacy-JSON default for other model paths, while common observations and provenance are written independently.
On failure, no completion marker is published; an existing marker is removed before retrying a fit in the same execution directory.
Full posterior/diagnostic artifact retention and convergence acceptance remain separate decisions; no chains are pruned.
Dagster registers `pyrenew_h`, `pyrenew_e`, and `pyrenew_he`, plus four Fable fusion assets.
Dagster sampler settings are defined in [`PyrenewConfig`](../dagster/defs/asset_config.py) and passed to the builder by the [model runner](../dagster/defs/asset_helpers.py).
Dagster uses 200 warmup iterations per chain in development and 1,000 in production; these override the standalone helper defaults.

## Validation

Run unit tests with `uv run pytest tests/pyrenew_builder -m 'not model_integration'`.
Run all three small NUTS fits with `uv run pytest tests/pyrenew_builder/test_inference.py`.
The tiny fits use two sequential chains and check selected count exports against unfiltered predictions from the same random key, Parquet round trips, labeled posterior/prediction dates, observations and fitting masks, diagnostics, and extension without refitting.
They check execution and output integrity, not convergence or forecast skill.
Formatter unit tests cover mixed calendars, trajectory identity, invalid counts, complete-week ED aggregation, interval summaries, and Hubverse conversion.

Run `uv run pytest tests/pyrenew_builder/test_pipeline.py` for pipeline coverage, including three small H/E/HE fits through samples, PDF plots, Hubverse conversion, and completed-fit discovery.
These tests use fixed synthetic surveillance feeds and PMFs, exercising the real freshness policy and publication lifecycle without accessing data services.
