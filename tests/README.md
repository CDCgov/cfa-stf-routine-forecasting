# Pipeline Tests

Tests are organized to match the `cfa.stf.routine` package layout:

- `data/`: tests for `cfa.stf.routine.data`
- `nowcastautogp/`: tests for `cfa.stf.routine.nowcastautogp`
- `fable/`: tests for `cfa.stf.routine.fable`
- `utils/`: tests for `cfa.stf.routine.utils`
- `integration/`: independent model tests and the cross-pipeline end-to-end test

The pipeline tests use real DataOps data when `cfa.cloudops.util.check_ext_env()` detects the external CFA environment and fall back to deterministic mocked data otherwise.
The data source can also be selected explicitly with `--e2e-data-mode real|mock`.

Each model has a standalone `just` recipe that runs one disease/location pair.
The NowcastAutoGP recipe covers weekly NHSN counts, weekly NSSP percentages, daily NSSP disease counts, and daily NSSP other counts.

```bash
just test-pyrenew mock CA covid
just test-fable mock CA covid
just test-nowcastautogp mock CA covid
```

Replace `mock` with `real` to use CFA DataOps data.
All arguments are optional; the defaults are `auto`, `CA`, and `covid`.

The combined test remains available through `just e2e auto`, `just e2e real`, or `just e2e mock`.

Builder tests live in `tests/pyrenew_builder`; tiny H/E/HE NUTS fits and DataTree checks run with `uv run pytest tests/pyrenew_builder/test_inference.py`.
`just test-pyrenew mock CA covid` runs all three models through publication with 200 warmup iterations, 20 retained samples per chain, two sequential chains, and maximum tree depth 6.
The full end-to-end test runs H/E/HE, daily and epiweekly Fable, NowcastAutoGP, all four fusions, and batch postprocessing.
Fable's draw count is matched to the two PyRenew chains' retained samples.
The test checks forecast endpoints, trajectory preservation, proportions, summaries, source manifests, and plots.

For a faster execution check matching CI:

```bash
uv run pytest tests/integration/test_pipeline_end_to_end.py --e2e-data-mode mock --pyrenew-warmup 5 --pyrenew-samples 3 --pyrenew-max-tree-depth 2
```

Use `--pyrenew-warmup`, `--pyrenew-samples` (per chain), and `--pyrenew-max-tree-depth` to change the integration settings.
These are execution and interoperability tests, not convergence acceptance tests.
Independent fusion tests reject draw mismatches, duplicates, and incomplete forecast trajectories, and cover skipped outputs and stale provenance.

The `just` recipes retain disposable results under `test_output/` and use `--e2e-force` to replace prior test workspaces.
Do not point them at the persistent Dagster development root, `test-output/pyrenew-builder/`.

## Reviewed NSSP observations

The Fable and NowcastAutoGP recipes also exercise a fixed synthetic NSSP vintage with exclusions at the beginning, middle, and end of the series.
To run just these reviewed-input fits, use `uv run pytest tests/integration -k reviewed_nssp`.
The cases check serialized observations and weekly sums, repeat serialization with different values on flagged dates, and verify forecast dates for every draw.
The NowcastAutoGP cases check the nowcast values against reporting age.
