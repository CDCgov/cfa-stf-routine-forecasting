# Mechanistic daily NSSP model

A mechanistic forecast of daily COVID-19 ED visits (NSSP counts), built on the public [`AlgebraicEpiModels`](https://github.com/CDCgov/AlgebraicEpiModels) packages.
This directory holds the Julia model and its two entry points.
It is not wired into the shared forecast pipeline yet; see [Not yet done](#not-yet-done).

## How it runs

Fitting this model from the start of its history is expensive, and advancing a fitted model by a week is cheap.
So the work is split in two:

1. **Fit once, upstream.** `fit_state.jl` fits the model to the fully reported ("settled") days of one report vintage and saves the filter state as a directory of parquet tables plus a `manifest.toml`.
   States are produced outside this repository, one per location, and published to blob storage.
2. **Resume here, every week.** `resume_forecast.jl` loads a saved state, takes the latest nowcast-corrected vintage, advances the filter and forecasts.
   It writes nothing back to the state.

A saved state has only seen settled days, so later revisions to recent NSSP counts cannot invalidate it.
On resume, newly settled days go into the restored filter.
The provisional tail, where reporting is still incomplete, goes into a copy of the filter that is discarded after the forecast.

A state carries everything needed to rebuild its model: the model configuration, priors, the location's seasonal curve, the weekday effect and the data its initial condition came from.
`resume_forecast.jl` therefore needs only the state directory and the new data.
Random streams are not saved; a resumed run is reseeded, so it matches an uninterrupted run in distribution, not draw for draw.

## The model

`model.jl` defines a single-population SEIRS model on the count scale.

- **Transmission:** the rate is `β(t) = γ · R0 · Rt(t) · forcing(t) / N`.
  - `R0` (`R0_baseline`) is a static parameter.
  - `forcing(t)` is a fixed seasonal curve for the location, from an indoor-activity climatology.
  - `Rt(t)` is a latent multiplier that reverts to 1 on a 30-day timescale (an AR(1) process).
    It absorbs what the seasonal curve misses; it is not the effective reproduction number.
- **Immunity:** recovered people return to susceptible after a mean of 180 days.
- **Observation:**
  - New infections pass through a two-stage delay chain before they count as ED visits.
  - Expected visits are scaled by an ascertainment level, which is a latent state with its own slowly wandering rate of decline.
  - A weekday effect, estimated once from the earliest vintage, multiplies the expected count.
  - Counts are negative binomial around that expectation.
- **Initial condition:** set from the first fitted count, with the susceptible fraction anchored at a peak in the early history.

Three static parameters are learned: `R0_baseline`, the stationary spread of `Rt` (`Rt_sigma_stat`) and the wander of the ascertainment trend (`ascertainment_trend_wander`).
The rest are fixed at the defaults in `model.jl`.

## Inference

The engine is a particle filter with split inference over the slow parameter, `[hyper.split_mixture]` in `config.toml`.

- `R0_baseline` is slow: the data only inform it over a season, and a single particle filter tends to collapse on one value.
  So it sits on a fixed grid of 41 values.
- Each grid value has its own particle filter (1,000 particles), which learns the other two static parameters with a Liu-West kernel.
- The grid values are weighted by how well their forecasts scored (CRPS at horizons of 1 to 6 weeks) on days that have since been observed.
  The weights are shrunk towards a reference filter that learns all three parameters at once.
- A forecast draws from the weighted mixture of the grid members.

All of this lives in the `ConfigurableEpi` package; `runner.jl` only prepares data and calls it.

## Files

  | File                            | Purpose                                                                                                                                            |
  | ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `model.jl`                      | The model: configuration schema, default priors, learned parameters and `build_model`.                                                             |
  | `runner.jl`                     | Data preparation, `fit_state` and `resume_forecast`.                                                                                               |
  | `resume_forecast.jl`            | Command line: state directory plus one vintage (JSON) to `samples.parquet`. The entry point this repository will run.                              |
  | `fit_state.jl`                  | Command line: reporting triangle (CSV) to state directory. Run upstream; here so the code that makes a state sits beside the code that resumes it. |
  | `config.toml`                   | The production settings `fit_state.jl` reads. A saved state carries the same settings.                                                             |
  | `Project.toml`, `Manifest.toml` | Pinned Julia environment. `ConfigurableEpi` and `AlgebraicEpiMech` are pinned to release `v0.3.3` by URL, subdirectory and tag.                    |
  | `test/`                         | A smoke test on a synthetic reporting triangle: the model builds and filters, and a state is fitted, saved and resumed.                            |

## Running it

Run the tests:

```bash
julia --project=src/cfa/stf/routine/mech_nssp_daily src/cfa/stf/routine/mech_nssp_daily/test/runtests.jl
```

Forecast from a saved state:

```bash
julia --project=src/cfa/stf/routine/mech_nssp_daily --threads=4 src/cfa/stf/routine/mech_nssp_daily/resume_forecast.jl --state-dir=states/NY --json-input=input.json --output-dir=out
```

The JSON input holds one nowcast-corrected vintage:

  | Key                   | Contents                                                                  |
  | --------------------- | ------------------------------------------------------------------------- |
  | `dates`               | Observation dates.                                                        |
  | `observations`        | Nowcast-corrected counts, `null` for a missing day.                       |
  | `raw_observations`    | Counts as reported.                                                       |
  | `reporting_fractions` | Estimated fraction of each day's final count already reported, in [0, 1]. |
  | `report_date`         | The vintage's report date. The forecast starts on this date.              |
  | `forecast_through`    | Optional last forecast date; the default horizon is 42 days.              |

Days up to the state's last day are never assimilated again and may be left out.

The output directory receives:

- `samples.parquet`: forecast draws of daily ED visits, in the same seven-column layout NowcastAutoGP writes (`date`, `.value`, `.draw`, `.variable`, `resolution`, `geo_value`, `disease`).
- `resume_diagnostics.toml`: the state date, how many days were newly settled or provisional, and how many days the state had already assimilated now show a different value.
  A count above zero there means the data have been revised since the state was fitted.

The settings in `config.toml` are sized for production (41 grid values of 1,000 particles each).
The test uses a much smaller configuration.

## Not yet done

- No pipeline adapter: nothing here downloads a state, builds the JSON input from `ForecastRun`, or calls `resume_forecast.jl`.
- No Dagster asset or model identifier.
- The container image and the CI Julia set-up do not instantiate this project, so CI does not run `test/runtests.jl`.
