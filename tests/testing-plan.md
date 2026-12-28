# Testing plan for the PyRenew builder and mechanistic NSSP PRs

Apply the [testing guide](README.md) to [#1409](https://github.com/CDCgov/cfa-stf-routine-forecasting/pull/1409) and [#1428](https://github.com/CDCgov/cfa-stf-routine-forecasting/pull/1428) using the fits and CI jobs already in each PR.
Keep live DataOps access out of required PR checks.
Use isolated Dagster runs to decide whether to put each change into production.

## First hour of reviewer time

- [ ] **10 minutes together.** Agree on who owns each PR's tests and who will check the Batch runs.
  Start with #1409 if it is ready first.
  Both PRs edit the reduced pipeline, integration helpers, CI workflow, and testing guide.
  Have the second author reconcile those files after the first lands and rerun both model jobs on the combined code.
- [ ] **20 minutes on #1409.** Check the saved-state boundary and per-draw assertions below.
  Look at the uncovered lines behind the failing patch coverage check.
  Prioritize any untested path that can silently skip a location or reuse an ineligible state.
- [ ] **20 minutes on #1428.** Check which regression guarantees would disappear with the old PyRenew tests.
  Ask the author to resolve the conflicts with `main` before interpreting another CI run.
  Keep the removal of daily Fable from [#1434](https://github.com/CDCgov/cfa-stf-routine-forecasting/pull/1434) and the two remaining epiweekly Fable fusions.
- [ ] **10 minutes together.** Agree on the live acceptance criteria and record the test image, partition, and isolated output locations to use.
  Check the deployment path before merging.
  Changes to Dagster definitions on `main` can [trigger deployment](../.github/workflows/containers.yaml), so finish acceptance before merging if deployment cannot be held separately.

This is a review budget.
Conflict resolution, writing assertions, CI, and Batch runs take additional time.

## Before merge

### #1409 · Resume the right filter state and publish every day

The [existing Julia integration test](https://github.com/CDCgov/cfa-stf-routine-forecasting/blob/4859c4c6c33c1c9a5c67bc26b94b5d4d875f3424/tests/integration/test_mech_nssp_daily_forecast.py) already fits and resumes a small state with recent reports, no new reports, and fully settled data.
Keep all three cases.

- [ ] In those same runs, compare the observed `(.draw, date)` pairs with the full product of the configured draw IDs and every day from the forecast date through the required final Saturday, each exactly once.
  Check nonnegative integer counts and trace one draw into the published COVID ED target.
  Dropping a single interior day from one draw must fail.
- [ ] In a synthetic state fit with zero revision margin, omit the last otherwise settled observation before the provisional tail.
  Check that the saved state ends on the previous observed settled day and that the omitted date falls in the resume window when its count arrives.
  Keep the separate no-new-reports case to protect the full forecast horizon.
- [ ] Verify that the synthetic pipeline publishes the mechanistic model for COVID only.
  Retain the existing tests for a missing location, an empty state store, interrupted publication, and a state from a later vintage.

### #1428 · Preserve the meaning of each signal across the migration

Keep the [builder tests](https://github.com/CDCgov/cfa-stf-routine-forecasting/tree/cf36d00ab956632648cc40723873eb7fdf56c1fd/tests/pyrenew_builder) for labeled predictions, validity flags, chain and draw identity, and publication.
Reuse their fixed feeds and tiny H, E, and HE fits.

- [ ] Port the behavior protected by the removed [reviewed NSSP cases](https://github.com/CDCgov/cfa-stf-routine-forecasting/blob/40602dcc49965b43f6449df863e1df3d7bd9100f/tests/integration/test_pyrenew_forecast.py) into a preparation test for E and HE.
  Perturb only flagged counts and check that the observations used for fitting, their dates, and reporting ages stay fixed.
  Stop before sampling.
- [ ] Preserve the [reporting-age regression](https://github.com/CDCgov/cfa-stf-routine-forecasting/blob/40602dcc49965b43f6449df863e1df3d7bd9100f/tests/test_pyrenew_model_inputs.py) with an interior gap and a hospital endpoint later than the ED endpoint.
  For an NSSP vintage of October 31 and delay probabilities (0.25, 0.50, 0.25), the expected reporting fractions on October 30, 29, and 27 are 0.25, 0.75, and 1.
  Verify the effective adjustment through the builder interface, allowing the offset representation to change.
- [ ] Verify complete daily ED and Saturday hospital trajectories for the requested signals in each retained draw.
  Trace a representative HE draw across both signals into the Hubverse output.
  Check that the E and HE fusions use the intended numerator and match Fable's draw count.

### One shared publication check

- [ ] Have the first PR author strengthen `tests/integration/test_pipeline_end_to_end.py` and the second extend its expected cases.
  Write down the expected `(location, disease, model)` combinations from the test scenario independently of the production registry.
  Compare them with the completed fits, `00_summary/sources.tsv`, and distinct keys in the final Hubverse tables.
  Require one manifest row per key and check any deliberate skip separately.
  Removing one model for CA while leaving it present for US must fail.
- [ ] Run `just test` and `DAGSTER_USER=test uv run dg check defs`.
  Use the existing CI jobs for the synthetic model fits and reduced pipeline with `--e2e-data-mode mock`.
  Confirm the intended tests ran after resolving conflicts, including the mechanistic Julia job and the builder H/E/HE job once both changes are present.
  Update the guide's model names, links, and reviewed-case counts with each merge.

## Before production use

Reuse a successful run if its image and configuration cover the candidate changes.
The remote GitHub Actions launch is disabled.
Use Dagster on Azure Batch with separate test output and state storage, and keep all results out of live publication.

- [ ] **#1409.** Follow the [CA COVID smoke test](https://github.com/CDCgov/cfa-stf-routine-forecasting/blob/4859c4c6c33c1c9a5c67bc26b94b5d4d875f3424/src/cfa/stf/routine/AlgebraicEpiModels/mech_nssp_daily_covid/smoke_test/README.md).
  Verify that a full-history fit actually ran, record runtime against the timeout, and match the resumed state to its manifest.
  Check the forecast and run postprocessing on the same isolated outputs.
  The general `end_to_end` job omits the mechanistic assets.
  Confirm state availability for intended locations before enabling Wednesday forecasts.
- [ ] **#1428.** Follow the [two-stage acceptance proposal](https://github.com/CDCgov/cfa-stf-routine-forecasting/pull/1428).
  First run a representative subset through H/E/HE, Fable, both fusions, and postprocessing with production sampler settings.
  Check that diagnostics are available and review divergences, effective sample sizes, convergence, and forecast plausibility against criteria agreed before the run.
  If that passes, run the full location and disease workload in isolation to establish resource needs and completion.
  Tiny CI fits cannot establish convergence or forecast equivalence.

For each run, record the commit and image, Dagster run ID, forecast date, input vintages, settings, elapsed time, and output paths.
Reconcile requested and published series, dates, draws, and skips.
Document any discrepancy and its disposition before rollout.
If a live failure reveals a software bug, add the smallest fixed-date synthetic regression that reproduces it.

## Defer until after these PRs

Change the local default from `auto` to `mock`, pin the general synthetic forecast date, and automate the repeated live checks as Dagster asset checks once the manual checks have proved useful.
Keep `real` available for targeted diagnosis.
Revisit scheduled runs after measuring Batch cost and runtime.
