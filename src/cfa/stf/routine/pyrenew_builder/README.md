# PyRenew builder models

This package defines and runs the three selected models from the experiment scaffold's `pyrenew-builder` arm using PyRenew commit `10b6969c71204b29ea25834f186fd16afde3c780` (`mem_data_submodule`).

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
    population_size=run.loc_pop,
    end_date=run.forecast_through,
    num_warmup=1000,
    num_samples=1000,
    seed=42,
    mcmc_args={"num_chains": 4, "chain_method": "sequential"},
)
result.model.print_summary()
result.model.mcmc.get_extra_fields()  # includes divergence indicators
result.samples.write_parquet("builder_predictions.parquet")
```

For H or E, use the matching constructor and `variant="h"` or `variant="e"`.
`load_surveillance_inputs` in `routine.data.data_access` can supply the inputs directly: request `{"nhsn"}` for H, `{"nssp"}` for E, and both for HE, with daily NSSP resolution.
Apply the disease and training-window filters before preparation.
When configuring parallel chains, provide enough JAX devices before importing JAX.

`prepare_data` creates `ObservationData` and calls `prepare_model_data`.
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

`ModelData.for_prediction` and `PredictionData.to_frame` supply period dates and population labels.
`result.samples` includes fitted-period targets and forecasts, with `quantity="expected"` for conditional means and `"posterior_predictive"` for sampled counts.
Filter `period_end > result.data.training_end` for forecasts.
Weekly forecasts include only complete Sunday–Saturday periods.
Initialization history is excluded.
Reporting adjustment is disabled for predictions.

These tables are not yet routine's `samples.parquet` schema.
Routine pipeline, Dagster, postprocessing, and Fable fusion integration remain subsequent work.

## Validation

Run unit tests with `uv run pytest tests/pyrenew_builder -m 'not model_integration'`.
Run all three small NUTS fits with `uv run pytest tests/pyrenew_builder/test_inference.py`.
The tiny fits check execution and dated output, not convergence or forecast skill.
