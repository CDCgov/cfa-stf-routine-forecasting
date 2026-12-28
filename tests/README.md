# Testing routine forecasts

**What could make a forecast look right and still be wrong?**

Name the mistake, say what a downstream user would observe, and choose the smallest test that distinguishes the correct result from that mistake.
A file can have the right schema, dimensions, and values while reporting a proportion as a count.

## Decide what belongs here

**Assume the upstream model implements its documented behavior correctly.
What could still go wrong in our pipeline?**

Test the choices we make, the inputs we supply, and how we interpret the results.
Run a small fit with the actual model on synthetic inputs to catch interface changes.
The upstream repository owns tests of its statistical algorithms.

- [NowcastAutoGP](../src/cfa/stf/routine/nowcastautogp/fit_nowcastautogp.jl).
  Check that our Julia code preserves gaps in the observation dates, separates nowcasts from stable observations, and requests the correct prediction dates.
  How the GP uses those time intervals belongs upstream.
- [Fable](../src/cfa/stf/routine/fable/fit_fable.R).
  We interpolate missing counts on the log scale before fitting.
  We can check that calculation on three dates without fitting an ETS or ARIMA model.
- [PyRenew](../src/cfa/stf/routine/pyrenew_hew/model_inputs.py).
  Check that our reporting delay inputs and offsets align with the data vintage when the ED and hospital series end on different dates.
  PyRenew owns the likelihood implementation.

### Shared pipeline and individual models

**Test a shared implementation once.
Check each independent implementation of a shared requirement.**

- **Shared calculations.** Test date arithmetic in [ForecastWindow](../src/cfa/stf/routine/forecast_window.py) and [ForecastRun](../src/cfa/stf/routine/forecast_run.py).
  Exercise exclusions and incomplete weeks in [data preparation tests](data/).
- **Shared lifecycle.** Use the small [TestPipeline subclass](test_forecast_pipeline.py) to exercise [ForecastPipeline](../src/cfa/stf/routine/forecast_pipeline.py) without fitting a model.
  Check that it honors declared input requirements, validates before loading data, and marks a fit complete only after successful publication.
- **Model choices.** Check which sources, resolution, and reporting age each configuration requests, how it prepares model inputs, and how it translates results.
  For example, Fable requests a four-day minimum reporting age.
  The base pipeline must honor whatever age a model requests.
- **Interoperability.** Every model writes its own samples, so apply the same checks for series, draws, dates, and units to each real writer.
  Check the full Hubverse mapping once in the shared publisher and trace a representative sample from each writer through publication.

For example, excluding the last two eligible days can move the last training date earlier.
Test once that the forecast end date stays fixed.
Then check that Fable passes the resulting number of days to R and that NowcastAutoGP puts the fixed end date in its Julia input.
Both adapters can fail independently even when the shared date arithmetic is correct.

## Choose a test

  | What could go wrong?                                   | Where to test it                                                                                                 | Evidence to look for                                                                                                            |
  | ------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
  | A reviewed observation leaks into a weekly total       | [Data preparation](data/)                                                                                        | Change only flagged counts. Retained values stay fixed and incomplete weeks disappear.                                          |
  | A missing date shifts the reporting delay              | [PyRenew inputs](test_pyrenew_model_inputs.py) or [NowcastAutoGP](nowcastautogp/test_reporting_delay_nowcast.py) | Compute reporting age from the vintage and observation dates, including a gap.                                                  |
  | A fusion averages daily proportions                    | [Proportion utilities](utils/test_prop_utils.py)                                                                 | Use unequal daily totals so the mean of ratios differs from the ratio of sums.                                                  |
  | A runtime drops a draw or changes units                | [Model integration](integration/)                                                                                | Read the real output in the consuming language. Check draw identities, dates, and units for each expected series.               |
  | A skipped fusion leaves an obsolete fit in the summary | [Storage and batch tests](utils/test_postprocess_forecast_batches.py)                                            | Start with an older success. Check the new outcome, manifest, and which rows the summary includes.                              |
  | A model disappears during collation                    | [Reduced pipeline](integration/test_pipeline_end_to_end.py)                                                      | Compare expected location, disease, and model combinations with the final tables. Check multiplicities where duplicates matter. |
  | An asset runs too soon                                 | [Dagster automation](test_dagster_automation.py)                                                                 | Simulate upstream events and observe which partitions Dagster requests.                                                         |

These are design examples.
Use the [pipeline contracts](../src/cfa/stf/routine/README.md) to decide what must hold for a particular change.
Test a shared rule once where it lives.
Add a second check when crossing a boundary introduces a different failure, such as a Julia writer producing a date type Python cannot read.

## Choose between synthetic and live data

**Use synthetic inputs for regression tests and pull request checks.** Choose values and dates that make a specific mistake observable.
For example, the [reviewed NSSP tests](integration/reviewed_nssp.py) change only the flagged counts and verify that the serialized model inputs stay identical.
A successful fit on today's data could miss that bug entirely.

**Use Dagster for routine checks against live DataOps inputs.** The question is whether the deployed image can read the intended data vintages, run on Azure Batch, and publish a complete forecast.
Run these checks on a schedule or on demand, independently of pull request checks, so an upstream outage doesn't block unrelated changes.
The [`end_to_end` job](../src/cfa/stf/routine/dagster/defs/jobs.py) selects CA and US and includes the model, fusion, and postprocessing assets.
The [remote GitHub Actions launch](../.github/workflows/containers.yaml) is currently disabled.

For a live check, use an isolated test output directory so older fits cannot fill gaps in the current run.
Verify the following even when Dagster reports success.

- Compare the selected NSSP and NHSN vintages with the freshness policy for the forecast date.
- Account for every requested location, disease, and model in the summary's `sources.tsv`, including reasons for any expected skips.
- Check the published tables against the completed fits and fusion inputs.
  Verify draw counts, required horizons within each draw, finite values, and target-specific bounds.

**Use local live-data runs to diagnose a specific failure.** Record the forecast date, selected data vintages, location, disease, and model configuration.
If the failure exposes a software bug, reproduce it with a small synthetic fixture and a fixed forecast date so the regression test still works after the upstream data change.

## Make the expected result independent

Use a few deliberately distinct dates, draws, and values.
Write out the answer or derive it by a different route from the implementation.
For example, the [fusion test](utils/test_prop_utils.py) sums daily counts 1 through 7 and pairs them with 63 other visits.
The expected weekly proportion is $28/(28 + 63)$.
That example checks the denominator as well as the order of operations.

For a publication change, trace one observation all the way to the fields that give it meaning.
Here is a one-row version of the [publication fixture](utils/test_postprocess_model_fit.py).
September 5 is three days after the September 2 reference date, even for a weekly target.
Changing the target label from a proportion to a count must break the test even if the numeric value stays the same.

```python
import datetime as dt

import polars as pl
import pytest

from cfa.stf.routine.utils.postprocess_model_fit import samples_to_hubverse


def test_weekly_proportion_keeps_its_target_and_units():
    row = pl.DataFrame(
        {
            "date": [dt.date(2026, 9, 5)],
            "geo_value": ["US"],
            "disease": ["covid"],
            ".variable": ["prop_disease_ed_visits"],
            "resolution": ["epiweekly"],
            ".draw": [4],
            ".value": [0.09],
        }
    )

    hub = samples_to_hubverse(row, "example", dt.date(2026, 9, 2))

    assert hub.height == 1
    assert hub.select("target", "horizon", "horizon_timescale", "value").row(0) == (
        "wk inc covid prop ed visits",
        3.0,
        "days",
        pytest.approx(0.09),
    )
```

For a whole forecast, first establish the expected series and draw count from the requested configuration.
Then check the exact date sequence for every expected location, target, and draw, including the first and last required horizons.
When the training cutoff varies across locations, include cases where a required date falls on different sides of that cutoff.
A global maximum date can hide a truncated draw.
Grouping only the rows present can hide an entirely missing draw.
Check historical and forecast dates separately when their inclusion rules differ.

## Separate software checks from scientific evaluation

- **Deterministic calculations.** Compare identifiers, dates, counts, and required types exactly.
  For floating-point calculations, choose tolerances based on scale and numerical precision.
  When a transformation handles missing observations, check the resulting values on a series with a known answer.
  The [interval tests](utils/test_postprocess_model_fit.py) use four known draws to distinguish interpolation rules and check what happens when a draw is missing.
- **Stochastic fits.** Use short fits to exercise the real interface.
  Check properties that should hold across seeds, such as valid support and complete trajectories.
  For a numerical claim, first look for a deterministic quantity.
  The [PyRenew integration check](test_pyrenew_model_inputs.py) uses a ratio of conditional means to verify that our inputs produce the intended reporting fractions.
  Prefer checking the public interface when it exposes the same information.
  If a simulation is necessary, explain the tolerance in terms of Monte Carlo variation and check it across seeds.
- **Forecast performance.** For a change intended to improve predictions, report a separate comparison with a baseline using the same forecast origins, as-of data vintages, targets, horizons, and scoring rule.
  State the expected effect and summarize the uncertainty in paired score differences.
  A reduced fit provides no evidence of calibration or improved forecast skill.

## Keep failures useful

- Name the condition and consequence.
  For a bug fix, use the issue and commit history to reconstruct the smallest case that reproduces the failure.
  Verify that the test fails before the fix.
  When replacing a test, preserve the downstream requirement it protected.
- Use fixed dates for calendar regressions.
  Pass small inputs explicitly or override the relevant fields in [factories.py](factories.py).
  Use temporary directories for real file round trips.
- Replace an external data source or expensive fit at its boundary.
  Keep the transformation under test real.
  Check call arguments when they define an external interface.
  Prefer observing the resulting artifact or state over asserting a sequence of private calls or exact log prose.
- Exercise missingness at the level where behavior can change.
  Check partly and entirely missing inputs when the pipeline handles them differently.
  When an invalid pair should be skipped, check the recorded reason and summary contents, including a valid pair processed afterward.
- Exercise retries with existing artifacts.
  Give the previous and current draws different values and verify that all published outputs reflect the current fit.
  When publication fails, check which artifacts downstream consumers can discover.
- During review, ask which plausible mistake would pass, which harmless refactor would fail, and what a new expensive run detects beyond existing tests.
  Use coverage to locate unexercised paths.
  An executed line can still produce the wrong answer.

## Run the checks

Run from the repository root.
Start with the affected file or test, then broaden the selection as needed.

```sh
uv run pytest tests/utils/test_postprocess_model_fit.py
just test
Rscript -e 'testthat::test_local("stfroutineforecasting")'
DAGSTER_USER=test uv run dg check defs
```

[Default CI](../.github/workflows/test.yaml) checks Dagster definitions and collects Python and R package coverage separately.
[Platform checks](../.github/workflows/r-cmd-check.yaml) also run R CMD check for relevant changes.
`just test` excludes the `model_integration` and `pipeline_e2e` markers.
It still includes [two direct Julia runner cases](nowcastautogp/test_nowcastautogp_parquet.py), which skip when Julia is absent.
Bare `uv run pytest` selects all three groups and can access live data.
Use `uv run pytest --e2e-data-mode mock` to run all three with synthetic surveillance inputs.

### Match CI with synthetic inputs

[Pipeline Run Check](../.github/workflows/pipeline-run-check.yaml) runs the following scenarios with synthetic inputs for relevant changes.
The models themselves run in their actual runtimes.
Pass `mock` explicitly because the model and reduced pipeline recipes default to `auto`, which selects live data when [`check_ext_env()` detects the external CFA environment](integration/model_test_utils.py).

```sh
just test-fable mock CA covid
just test-pyrenew mock CA covid
just test-nowcastautogp mock CA covid
just e2e mock
```

The model recipes default to `CA` and `covid`.
PyRenew covers H, E, and HE.
NowcastAutoGP covers weekly NHSN counts, weekly NSSP percentages, and daily disease and other NSSP counts.
The reduced pipeline runs selected configurations, a fusion, and batch publication locally.
It bypasses remote Dagster execution and Azure Batch.
For changes to the container image or runtime dependencies, run a small smoke test in the built image that reaches the affected code.

- **Forecast date.** The [mock generator](integration/generate_test_data.py) uses today's date, so record the forecast date when diagnosing a failure.
- **Output.** The model recipes replace their own directories under `test_output/`.
  `just e2e mock` replaces the entire `test_output/` tree, including retained model runs.
  To use temporary storage, run `uv run pytest -m pipeline_e2e --e2e-data-mode mock`.
- **Reviewed NSSP.** Each model recipe also exercises a fixed synthetic vintage with exclusions at the beginning, middle, and end of the series.
  Run just those eight fits with `uv run pytest tests/integration -k reviewed_nssp`.
  The [shared checks](integration/reviewed_nssp.py) perturb flagged values, compare serialized inputs, independently compute weekly sums, and check dates within returned draws.
  The NowcastAutoGP cases also verify nowcast values by reporting age.

### Diagnose a live-data failure locally

With DataOps access, pass `real` explicitly to exercise the live data loader for the affected model.
For example, run `just test-fable real CA covid` to inspect the retained output under `test_output/fable/`.
The reviewed NSSP cases still use their fixed synthetic vintage, and [Fable's injected missing-data case](integration/test_fable_forecast.py) runs only in `mock` mode.
Switching to `real` changes the inputs while execution stays local.
