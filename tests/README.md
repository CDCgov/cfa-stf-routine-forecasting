# Pipeline Tests

Tests are organized to match the `cfa.stf.routine` package layout:

- `data/`: tests for `cfa.stf.routine.data`
- `nowcastautogp/`: tests for `cfa.stf.routine.nowcastautogp`
- `AlgebraicEpiModels/mech_nssp_daily_covid/`: tests for `cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid`
- `fable/`: tests for `cfa.stf.routine.fable`
- `pyrenew_hew/`: tests for `cfa.stf.routine.pyrenew_hew`
- `utils/`: tests for `cfa.stf.routine.utils`
- `integration/`: independent model tests and the cross-pipeline end-to-end test

The pipeline tests use real DataOps data when `cfa.cloudops.util.check_ext_env()` detects the external CFA environment and fall back to deterministic mocked data otherwise.
The data source can also be selected explicitly with `--e2e-data-mode real|mock`.

Each model has a standalone `just` recipe that runs one disease/location pair.
The PyRenew recipe runs the H, E, and HE versions once each; the NowcastAutoGP recipe runs weekly NHSN counts, weekly NSSP percentages, daily NSSP disease counts, and daily NSSP other counts.
The mechanistic daily NSSP recipe first fits a small saved filter state, then resumes it; it runs for covid only.

```bash
just test-fable mock CA covid
just test-pyrenew mock CA covid
just test-nowcastautogp mock CA covid
just test-mech-nssp-daily mock CA covid
```

Replace `mock` with `real` to use CFA DataOps data.
All arguments are optional; the defaults are `auto`, `CA`, and `covid`.

The combined test remains available through `just e2e auto`, `just e2e real`, or `just e2e mock`.

## Reviewed NSSP observations

Each model recipe also exercises a fixed synthetic NSSP vintage with exclusions at the beginning, middle, and end of the series.
To run just these eight fits, use `uv run pytest tests/integration -k reviewed_nssp`.
The cases check serialized observations and weekly sums, repeat serialization with different values on flagged dates, and verify forecast dates for every draw.
The NowcastAutoGP cases check the nowcast values against reporting age.
The fast suite (`just test`) checks the corresponding reporting fractions in PyRenew's ED likelihood.
