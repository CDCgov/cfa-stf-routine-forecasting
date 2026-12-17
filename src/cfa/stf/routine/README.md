# Adding a forecasting model

This package contains the single-location model pipelines used by routine forecasting.
New models should extend [`ForecastPipeline`](forecast_pipeline.py), which owns the common lifecycle:

1. validate the model configuration;
2. calculate the training window and load the requested surveillance data;
3. create a [`ForecastRun`](forecast_run.py) with canonical paths and run metadata;
4. serialize common model inputs;
5. fit the model and write forecast samples; and
6. create standard plots, credible intervals, and a Hubverse table.

Existing implementations are useful references:

- [`fable/forecast_fable.py`](fable/forecast_fable.py) is the smallest example.
- [`nowcastautogp/forecast_nowcastautogp.py`](nowcastautogp/forecast_nowcastautogp.py) shows a model with its own configuration, input conversion, and external runtime.
- [`pyrenew_builder/forecast_pyrenew.py`](pyrenew_builder/forecast_pyrenew.py) uses one subclass for H, E, and HE, preparing dated observations directly from shared surveillance inputs.

PyRenew H/E/HE and their four Fable fusion assets are registered in Dagster.
The [builder package](pyrenew_builder/README.md) provides H, E, and HE model construction, fitting, dated predictions, and a shared publication pipeline using PyRenew commit `6805bdfb6cb236ed51f0e4f02566d3763e9381ba`.

PyRenew's `modeldata` DataTree variables use `quantity="expected"` for the expected count conditional on one posterior draw and `quantity="posterior_predictive"` for a count sampled with observation noise.
These variable attributes correspond to the former `predicted` and `observed` quantities.
The DataTree retains separate `posterior`, `predictions`, `observed_data`, and `sample_stats` groups.
The `observed_data` group holds the original surveillance observations.
Use posterior predictive counts for forecast samples.
The output names `observed_ed_visits` and `observed_hospital_admissions` refer to those simulated counts, not historical data.
The builder formatter converts these counts to routine samples, and `PyRenewPipeline` publishes them through this lifecycle.
The [Dagster configuration guide](dagster/README.md) describes their resources, automation, and fusion requirements.

## 1. Create the model package

Add a directory such as `src/cfa/stf/routine/my_model/`, including an `__init__.py` and a `forecast_my_model.py`.
Keep bundled scripts and other runtime assets in the same directory.
If another module needs stable paths to those assets, add them to [`_paths.py`](_paths.py).

A minimal pipeline looks like this:

```python
import datetime as dt
import logging
from pathlib import Path

import polars as pl

from cfa.stf.routine.data.data_access import ForecastSourceName
from cfa.stf.routine.forecast_pipeline import ForecastPipeline
from cfa.stf.routine.forecast_run import ForecastRun


class MyModelPipeline(ForecastPipeline):
    def __init__(self, *, n_samples: int, **kwargs) -> None:
        super().__init__(**kwargs)
        self.n_samples = n_samples

    @property
    def model_name(self) -> str:
        # This becomes the model output directory name and must be stable.
        return "my_model"

    @property
    def sources(self) -> set[ForecastSourceName]:
        # Valid sources are currently "nssp" and "nhsn".
        return {"nssp"}

    def run_model(self, run: ForecastRun) -> None:
        # Replace this example with the real fit and forecast implementation.
        samples = pl.DataFrame(...)
        samples.write_parquet(run.model_dir / "samples.parquet")


def main(
    disease: str,
    loc: str,
    output_dir: Path | str,
    n_lookback_days: int | None,
    n_samples: int,
    forecast_date: dt.date,
    fail_on_stale_data: bool = False,
    logger: logging.Logger | None = None,
) -> None:
    if logger is None:
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)
    MyModelPipeline(
        disease=disease,
        loc=loc,
        output_dir=output_dir,
        n_lookback_days=n_lookback_days,
        forecast_date=forecast_date,
        fail_on_stale_data=fail_on_stale_data,
        n_samples=n_samples,
        logger=logger,
    ).execute()
```

The base constructor arguments in the example are shared by all models.
Put model-specific settings on the subclass, preferably as keyword-only arguments.
The module-level `main()` function is the boundary used by orchestration and integration tests; it should construct the pipeline and call `execute()`.
Accept an optional logger so orchestrators can preserve their structured logging context.
Configure the default Python logger only when the caller does not provide one.

## 2. Implement the required contracts

Every subclass must implement:

- `model_name`: a stable, filesystem-safe name.
  Outputs are grouped under this name, so changing it changes downstream paths.
- `sources`: the surveillance inputs to load.
  The currently supported values are `"nssp"` (daily emergency-department visits) and `"nhsn"` (epiweekly hospital admissions).
  At least one source is required.
  Supporting a new source also requires changes to [`data/data_access.py`](data/data_access.py) and [`data/prep_data.py`](data/prep_data.py).
- `run_model(run)`: run the model and create a standardized `run.model_dir / "samples.parquet"`.

Common input serialization writes retained observations to `data/combined_data.tsv` and release provenance to `data/surveillance.json`.
The `include_model_fit_json` property defaults to `True` to preserve existing artifacts.
Models that consume `run.surveillance` directly can override it to `False`, as the builder pipeline does, to omit `data_for_model_fit.json`.

`ForecastWindow` is the source of truth for the report-anchored training bounds and final forecast date.
Set `n_lookback_days` to `None` to retain all supported training history, beginning March 1, 2022.
A positive integer limits training data to that many days before the report date, subject to the same earliest supported date.
`ForecastRun` combines that configured window with the surveillance observations that were actually retained, the population, and the model output paths.
In particular, use `run.model_dir`, `run.data_dir`, and `run.model_run_dir` rather than rebuilding paths in model code.
The shared loader uses the latest published NSSP review snapshot and matches its exclusions to the selected data vintage and location.
When the snapshot or its matching review date is missing, the upstream loader warns and supplies no exclusions.
Flagged disease and total counts are removed before weekly aggregation, model serialization, and plotting.
Epiweekly NSSP totals require seven retained daily observations.
Canonical reviews currently cover NSSP.
Models set `minimum_reporting_age_days` internally as the minimum number of calendar days between an eligible observation and the forecast date.
The run's `forecast_window` records this requirement.
Output paths are determined by execution, location, disease, and model, independently of the training window.
The resulting layout is:

```text
<output_dir>/<run_timestamp>_<execution_id>/<location>/<disease>/<model_name>/
    data/
      combined_data.tsv
      data_for_model_fit.json
    samples.parquet
    ci.parquet
    hubverse_table.parquet
```

The base pipeline creates `data/`, `combined_data.tsv`, and surveillance provenance from retained observations.
Legacy pipelines also receive `data_for_model_fit.json`; builder pipelines opt out.
Every row of `combined_data.tsv` is a training observation.
Its columns are `date`, `geo_value`, `disease`, `.variable`, `.value`, and `resolution`.
The model creates `samples.parquet`; common post-processing creates `ci.parquet`, figures, and `hubverse_table.parquet`.
Models and fusions use the shared Python `postprocess_model_fit_dir` utility.
It reads samples once, reuses an existing `ci.parquet` or uses PolarBayes `summarize_frame` to compute medians and central 50%, 80%, and 95% credible intervals, and renders identity and log10 PDFs with plotnine.
Hubverse output contains samples, matching the production R pipeline.
Horizons are measured in days for both daily and epiweekly targets, and historical samples are retained.
Forecasttools supplies tabular I/O and the existing fusion helpers; shared post-processing does not invoke R.

Models and postprocessing in the same Dagster run share an execution directory.
`run_timestamp` is the execution start time in `America/New_York`, formatted as `YYYY-MM-DD-HH-MM-SS`; `execution_id` is the Dagster run ID or a UUID for standalone invocations.
The execution root contains `run_config.yaml` and `execution.json`.
Each fit records its training-window settings in `metadata.json` and receives an empty `_COMPLETE` marker after all outputs are successfully published.
If a fusion has any missing or nonfinite sample proportions, it logs a warning and records its inputs and reason in `_SKIPPED`.
Summaries omit that location, disease, and fusion model until a successful fusion supersedes the skip.

### Forecast sample format

Standard post-processing expects `samples.parquet` in long format with these columns:

  | Column       | Meaning                                              |
  | ------------ | ---------------------------------------------------- |
  | `date`       | Forecast target date, stored as a date               |
  | `.draw`      | Integer draw identifier                              |
  | `geo_value`  | Location abbreviation                                |
  | `disease`    | Disease identifier                                   |
  | `.variable`  | Forecast variable name, such as `observed_ed_visits` |
  | `.value`     | Numeric forecast value                               |
  | `resolution` | `daily` or `epiweekly`                               |

Additional identifiers such as `.chain` or `.iteration` are allowed when relevant.
Draws should form coherent trajectories: the same `.draw` identifies values belonging to one sample across forecast dates.
See [`fable/fit_fable.R`](fable/fit_fable.R) for an R writer and NowcastAutoGP's [`forecast_nowcastautogp.py`](nowcastautogp/forecast_nowcastautogp.py) for a non-R writer.

## 3. Declare input resolution and use hooks only where needed

The base pipeline prepares and serializes daily ED-visit inputs by default.
Override the `ed_visit_input_resolution` property with `"epiweekly"` when a model requires ED visits aggregated to complete MMWR weeks.
The declared resolution applies consistently to both `combined_data.tsv` and `data_for_model_fit.json`.

The base class also provides optional hooks for model-specific preparation:

  | Hook                           | Use it to                                                |
  | ------------------------------ | -------------------------------------------------------- |
  | `validate_configuration()`     | Reject invalid option combinations before loading data   |
  | `prepare_model_artifacts(run)` | Create model-specific inputs, such as JSON or parameters |
  | `minimum_reporting_age_days`   | Require a minimum age for observations used in training  |

Do not override `execute()`, `build_forecast_run()`, `prepare_input_artifacts()`, or `publish_outputs()` unless the shared lifecycle itself must change.
Keeping those methods common preserves data freshness checks and compatible outputs.
`run_model()` is responsible for any native-output conversion needed to leave a standardized `samples.parquet` for publishing.

`run.forecast_window.min_allowed_training_date` and `run.forecast_window.max_allowed_training_date` are the inclusive bounds for training observations.
`run.first_training_date` and `run.last_training_date` are instead derived from the observations actually retained.
For daily models, forecasting often means generating `run.n_forecast_days` days from that observed last training date through `run.forecast_through`.
See the Fable implementation.
Fable and NowcastAutoGP without a nowcast source use data through four calendar days before the forecast date.
NowcastAutoGP with a nowcast source defaults to one day, which sets the inclusive upper training bound to the day before the forecast date.

## 4. Add orchestration explicitly

Pipeline subclasses are not discovered automatically.
To run the new model in production, update [`dagster/defs/`](./dagster/defs/) to:

1. import the new module-level `main()` function;
2. define any model-specific Dagster config;
3. add a helper or asset that passes the shared and model-specific options; and
4. connect the asset to fusion and batch post-processing dependencies when its output is consumed there.

Declare the correct upstream data asset dependencies for the pipeline's `sources`.
Keep this orchestration change separate from the model class so the single-location pipeline remains directly testable.

Models and postprocessing share `resources.output_config.config.output_basedir`; location overrides apply to training settings.
The output root defaults to `output` in production and `test-output/pyrenew-builder` otherwise.
This shared setting covers automated runs as well as manual runs; explicit run-config overrides take precedence.
It stays within the existing `test-output` storage mounts.
For standalone calls, pass `output_dir=Path("test-output/pyrenew-builder/<forecast-date>_forecasts")` to each model and the same directory as `base_forecast_dir` to batch postprocessing.
Discovery scans executions within that date directory and does not filter by currently enabled Dagster assets or code revision.
Runs sharing the configured root share results; use a fresh root to isolate incompatible implementations.
Test workspaces remain separate under temporary directories or `test_output`.
Set `n_lookback_days` in each model's resource config: `fable_e_other_config`, `pyrenew_config`, or `nowcastautogp_e_pct_epiweekly_config`.
Fable and PyRenew default to 150 days; NowcastAutoGP defaults to all supported history (`null`) in production and 150 days otherwise.
An explicitly set `n_lookback_days` in `model_base_config.config_overrides` takes precedence for that location across models; omitting it preserves each model's setting, while `null` selects all supported history.
Set `fail_on_stale_data` in `model_base_config` to apply one stale-input policy across locations.
Remove `exclude_last_n_days` from saved Dagster launch configurations and retire `--exclude-last-n-days` and `--exclude-date-ranges` from standalone invocations.
Four fusion assets pair E/HE with daily or epiweekly Fable outputs.
The retained `fusion.py` utilities combine disease ED visit draws with Fable other-visit draws to compute `disease / (disease + other)` proportions.
Named `FusionSpec` entries remain in `FUSION_SPECS` for provenance validation of historical outputs.
The Dagster fusion runner discovers completed input pairs from the shared root and calls `materialize_fusion`.
Fusion requires identical integer draw-ID sets and complete forecast coverage for every trajectory.
Draw mismatches fail explicitly; fusion does not prune or resample.
The configured draw counts must agree after thinning.
Warmup iterations do not contribute to those counts.
Postprocessing saves combined tables in `00_summary/hub_tables/<forecast_date>-<disease>-hubverse-table.parquet` and merged figures in `00_summary/figures/<disease>/`.
It records the latest outcomes in `00_summary/sources.tsv`, with columns `location`, `disease`, `model`, `path`, `status`, and `reason`.
Rows with `status=complete` supply the summary tables and figures.
Rows with `status=skipped` point to the skipped fusion directory and give the reason recorded in `_SKIPPED`.
It includes every disease with completed, current fits in the forecast-date directory.
Rerun a fusion after updating its inputs; postprocessing and plot collation raise an error if a fusion's recorded inputs differ from the latest completed fits, an input is missing, or its provenance cannot be validated.

## 5. Test the model

At minimum, add tests that cover:

- construction through `main()` and propagation of all shared options, modeled on [`tests/test_forecast_entrypoints.py`](../../../../tests/test_forecast_entrypoints.py);
- `model_name`, `sources`, configuration validation, hook behavior, and calls into the model runtime, modeled on [`tests/test_model_pipelines.py`](../../../../tests/test_model_pipelines.py);
- one small single-location integration run that asserts `samples.parquet` and `hubverse_table.parquet` are produced, modeled on the files in [`tests/integration/`](../../../../tests/integration/); and
- output schema and cross-language interoperability if the model writes Parquet outside Python/Polars.

Run the fast suite while developing:

```shell
uv run pytest -m "not pipeline_e2e and not model_integration"
uv run ruff check src tests
uv run ruff format --check src tests
```

Then add a model-specific recipe to the [`Justfile`](../../../../Justfile) and run its integration test with small sample and iteration counts.
Run the full end-to-end pipeline when the model participates in fusion or batch post-processing:

```shell
just e2e mock
```
