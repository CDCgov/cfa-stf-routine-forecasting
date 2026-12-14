# NowcastAutoGP integration

This directory is the model-specific adapter between the shared forecast pipeline and [`NowcastAutoGP.jl`](https://github.com/CDCgov/NowcastAutoGP).
It is not a standalone pipeline implementation.

## Responsibility boundary

The shared `ForecastPipeline` owns:

- training-window calculation and surveillance-data loading;
- daily-to-epiweekly NSSP aggregation;
- `ForecastRun`, output directories, and common serialized artifacts;
- standard plots, credible intervals, and Hubverse output.

The NowcastAutoGP adapter owns:

- validation of supported target combinations;
- selection of one training series from `ForecastRun`;
- optional reporting-delay or Hubverse nowcast trajectories;
- NowcastAutoGP JSON serialization and Julia invocation.

The model input is built directly from the loaded NSSP or NHSN frame.
`combined_data.tsv` remains a shared plotting and interchange artifact; NowcastAutoGP does not reread it to reconstruct data already present in memory.

## Supported configurations

  | Target | Frequency          | `ed_visit_type`               |
  | ------ | ------------------ | ----------------------------- |
  | NSSP   | daily or epiweekly | `observed`, `other`, or `pct` |
  | NHSN   | epiweekly          | `observed`                    |

For epiweekly NSSP forecasts, the shared loader retains only complete MMWR weeks.
For both frequencies, posterior predictions cover the selected training dates and continue through `forecast_through`.
The Julia adapter derives the number of forecast steps from those two dates and rejects partial-step horizons.
Percentage inputs are calculated from the aggregated disease and other-visit counts.

Nowcast modes are:

- `none`: fit from retained observations dated at least four calendar days before the forecast date;
- `reporting-delay`: adjust retained recent counts using their calendar reporting ages and a reporting-delay PMF;
- `hubverse`: read probabilistic NHSN trajectories from one materialized `model-output/CFA-nowcastNHSN/*.parquet` artifact.

## Files

- `forecast_nowcastautogp.py`: pipeline subclass, nowcast-source resolution, and Julia invocation.
- `nowcast.py`: fixed-data nowcast source for callers supplying precomputed trajectories.
- `prep_nowcastautogp_data.py`: training-series selection and JSON serialization.
- `reporting_delay_nowcast.py`: reporting-delay nowcast implementation.
- `fit_nowcastautogp.jl`: thin Julia adapter that calls `NowcastAutoGP` and writes standardized `samples.parquet` output.
- `Project.toml` and `Manifest.toml`: pinned Julia environment.

The JSON input is written as `{model_dir}/{model_name}_input.json`.
The Julia adapter writes `{model_dir}/samples.parquet`; the shared publication stage creates the remaining standard outputs.

Model identifiers use `nowcastautogp_{target}_{frequency}`, with an `_other` or `_pct` suffix for those NSSP visit types.
Downstream model-name mappings in [the handbook](https://github.com/cdcent/cfa-stf-handbook) and [the Hubverse processor](https://github.com/cdcent/cfa-hubverse-processor) must use these identifiers, including any identifiers embedded in fusion model names.
Dagster uses the `NowcastAutoGP` asset group and sensor, the `nowcastautogp_e_pct_epiweekly` asset, and the `nowcastautogp_e_pct_epiweekly_config` resource; set `n_lookback_days` in that resource's config to choose the training history.

Each location/disease fit has a default Julia subprocess timeout of 7,200 seconds (two hours).
Set `timeout_seconds` in `resources.nowcastautogp_e_pct_epiweekly_config.config` in Dagster, or pass it to the Python entrypoint or pipeline constructor, to choose a different positive, finite limit.
Set it to `null` in Dagster YAML or `None` in Python to disable the timeout:

```yaml
resources:
  nowcastautogp_e_pct_epiweekly_config:
    config:
      timeout_seconds: null
```

The limit includes Julia startup, fitting, forecasting, and sample output; it excludes data preparation, Python publication, and time waiting for a worker.
On timeout, Python kills and waits for Julia, then raises `subprocess.TimeoutExpired`, failing the fit without creating its `_COMPLETE` marker.
Other fits can finish, and downstream discovery ignores the incomplete fit.
The separate fusion and postprocessing automation sensors can run using completed inputs once their upstream assets are no longer in progress.
Postprocessing requires at least one upstream materialization; dependent steps in the same failed run can be skipped, with continuation handled by the separate sensors.
