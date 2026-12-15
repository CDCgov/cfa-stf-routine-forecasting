# Mechanistic daily NSSP model

A mechanistic forecast of daily COVID-19 ED visits (NSSP counts), built on the public [`AlgebraicEpiModels`](https://github.com/CDCgov/AlgebraicEpiModels) packages.
This directory holds the Julia model, its two entry points and the Python code that runs both in routine forecasting; see [In the routine pipeline](#in-the-routine-pipeline).

## How it runs

Fitting this model from the start of its history is expensive, and advancing a fitted model by a week is cheap.
So the work is split in two:

1. **Fit occasionally ("pre-baking").** `fit_filter_state.jl` fits the model to the fully reported ("settled") days of one NSSP version and saves the filter state as a directory of parquet tables plus a `manifest.toml`, one per location.
   The critical part of getting this correct is not pre-baking on data that then gets heavily revised in future data issues.
2. **Resume every week.** `resume_forecast.jl` loads a saved filter state, takes the latest data vintage, advances the filter with its expected counts scaled to the latest nowcast backfill estimates, and forecasts.
   It writes nothing back to the stored filter state because we expect the most recent data to be revised.

Both halves run in this repository, on the same NSSP feed.

A filter state carries everything needed to rebuild its model: the model configuration, priors, the location's seasonal curve, the weekday effect and the data its initial condition came from.
`resume_forecast.jl` therefore needs only the filter state directory and the new data.
Random streams are not saved; a resumed run is reseeded, so it matches an uninterrupted run in distribution, not draw for draw.

## The model

`model.jl` defines a single-population SEIRS model on the count scale.
New infections also enter a delay compartment $O$, which they leave as ED visits.

```math
\begin{aligned}
\frac{dS}{dt} &= -\beta(t)\,S I + \omega R, &
\frac{dE}{dt} &= \beta(t)\,S I - \sigma E, \\
\frac{dI}{dt} &= \sigma E - \gamma I, &
\frac{dR}{dt} &= \gamma I - \omega R, \\
\frac{dO}{dt} &= \beta(t)\,S I - \delta O.
\end{aligned}
```

### Transmission

```math
\beta(t) = \frac{\gamma\,R_0\,M(t)\,\chi(t)}{N},
\qquad
\chi(t) = 1 + \kappa\,\bigl(c(t) - 1\bigr)
```

- $R_0$ (`R0_baseline`) is a static parameter.
- $c(t)$ is the location's indoor-activity climatology, a fixed annual curve with mean 1, and $\kappa$ is the share of transmission it forces.
- $M(t)$ (`Rt` in the code) is a latent multiplier that absorbs what the seasonal curve misses; it is not the effective reproduction number.
  Its logarithm reverts to 0 with correlation time $\tau$ and stationary standard deviation $\sigma_M$:

```math
\log M(t + \Delta) \mid \log M(t) \sim
\mathcal{N}\bigl(a \log M(t),\; \sigma_M^2\,(1 - a^2)\bigr),
\qquad a = e^{-\Delta / \tau}
```

### Observation

The expected count on day $t$ is the day's outflow from $O$, scaled by an ascertainment level $\alpha$, a weekday multiplier $w$ and the day's reporting fraction $f_t$:

```math
\mu_t = f_t\,\alpha(t)\,w_{d(t)} \int_{\text{day } t} \delta\,O(s)\,ds
```

$f_t$ is the share of the day's final count expected to have been reported so far.
It is below 1 only on the provisional days before the NSSP version date; on settled days and forecast days it is 1.

Ascertainment is a latent state.
Its logarithm falls at a rate $r$ per year, and $r$ is itself a random walk:

```math
\frac{d \log \alpha}{dt} = -\frac{r(t)}{365.25},
\qquad
r(t + \Delta) = r(t) + \eta \sqrt{\frac{3\,\Delta}{365.25}}\;\varepsilon,
\quad \varepsilon \sim \mathcal{N}(0, 1)
```

$\eta$ (`ascertainment_trend_wander`) is how far $\log \alpha$ strays from a straight line over one year, as a standard deviation.

Counts are negative binomial about $\mu_t$, with a dispersion that widens on some weekdays:

```math
\operatorname{Var}(y_t) = \mu_t + \frac{\mu_t^2}{\phi_t},
\qquad
\frac{1}{\phi_t} = \frac{1}{\phi} + s_{d(t)}^2
```

The weekday multipliers $w_d$ (mean 1) and extra variances $s_d^2$ are estimated once, from the earliest vintage.
$y_t$ is the count as reported, so a provisional day keeps the variance of the count that was actually seen.

### Initial condition

The compartments are set from the first fitted count, with the susceptible fraction anchored at a peak in the early history.
Only fully reported days of that history are used.

### Parameters

  | Symbol     | Meaning                            | Value                                          |
  | ---------- | ---------------------------------- | ---------------------------------------------- |
  | $1/\sigma$ | Mean latent period                 | 2 days                                         |
  | $1/\gamma$ | Mean infectious period             | 1.5 days                                       |
  | $1/\omega$ | Mean duration of immunity          | 180 days                                       |
  | $1/\delta$ | Mean delay from infection to visit | 6.6 days                                       |
  | $N$        | Population                         | From the location table                        |
  | $\kappa$   | Seasonally forced share            | 0.8                                            |
  | $\tau$     | Correlation time of $M$            | 30 days                                        |
  | $\phi$     | Baseline dispersion                | 140                                            |
  | $R_0$      | Baseline reproduction number       | Learned; prior mean 2, standard deviation 0.75 |
  | $\sigma_M$ | Stationary spread of $\log M$      | Learned (`Rt_sigma_stat`); prior mean 0.05     |
  | $\eta$     | Wander of the ascertainment trend  | Learned; prior mean 0.1                        |

$\alpha$ starts near 0.005 visits per infection and $r$ near 0.19 per year.
The fixed values are the defaults in `model.jl`.

## Inference

The engine is a particle filter with split inference over the slow parameter, `[hyper.split_mixture]` in `config.toml`.

- `R0_baseline` is slow: the data only inform it over a season, and a single particle filter tends to collapse on one value.
  So it sits on a fixed grid of 41 values.
- Each grid value has its own particle filter (1,000 particles), which learns the other two static parameters with a Liu-West kernel.
- The grid values are weighted by how well their forecasts scored (CRPS at horizons of 1 to 6 weeks) on days that have since been observed.
  The weights are shrunk towards a reference filter that learns all three parameters at once.
  The scored forecasts are made at full reporting ($f = 1$), since they are compared with settled counts; reporting fractions apply only when the provisional days are assimilated for a forecast.
- A forecast draws from the weighted mixture of the grid members, with weights $\pi_k$ on the grid values $R_0^{(k)}$:

```math
p\bigl(y_{t+h} \mid y_{1:t}\bigr) =
\sum_{k=1}^{41} \pi_k\; p\bigl(y_{t+h} \mid y_{1:t},\; R_0 = R_0^{(k)}\bigr)
```

All of this lives in the `ConfigurableEpi` package; `runner.jl` only prepares data and calls it.

## Files

  | File                                  | Purpose                                                                                                                                |
  | ------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
  | `model.jl`                            | The model: configuration schema, default priors, learned parameters and `build_model`.                                                 |
  | `runner.jl`                           | Data preparation, `fit_filter_state` and `resume_forecast`.                                                                            |
  | `resume_forecast.jl`                  | Command line: filter state directory plus one vintage (JSON) to `samples.parquet`. The entry point this repository runs.               |
  | `fit_filter_state.jl`                 | Command line: reporting triangle (CSV) to filter state directory.                                                                      |
  | `config.toml`                         | The production settings `fit_filter_state.jl` reads. A saved filter state carries the same settings.                                   |
  | `Project.toml`, `Manifest.toml`       | Pinned Julia environment. `ConfigurableEpi` and `AlgebraicEpiMech` are pinned to release `v0.3.3` by URL, subdirectory and tag.        |
  | `test/`                               | A smoke test on a synthetic reporting triangle: the model builds and filters, and a filter state is fitted, saved and resumed.         |
  | `indoor_activity_climatology.csv`     | The seasonal curves `fit_filter_state.jl` reads; see [The climatology table](#the-climatology-table).                                  |
  | `fit_mech_nssp_daily_filter_state.py` | The filter state fit: builds the vintaged counts from the latest NSSP data, runs `fit_filter_state.jl` and publishes the filter state. |
  | `forecast_mech_nssp_daily.py`         | The forecast adapter: `MechNSSPDailyPipeline` and its `main()`.                                                                        |
  | `filter_state.py`                     | Publishes a fitted filter state and finds a location's newest one.                                                                     |
  | `prep_mech_nssp_daily_data.py`        | Builds the JSON vintage from a forecast run's NSSP data.                                                                               |

## In the routine pipeline

Two Dagster assets run the model, one for each half of the work.
Both read NSSP counts from the comprehensive NSSP gold dataset, so a filter state and the forecasts resumed from it see the same feed.

### Saved filter states

Filter states persist from week to week, so they are kept apart from the forecast outputs, in their own blob containers.
On Azure Batch, `stf-routine-forecasting-prod-filter-states` is mounted at `filter-states` and `stf-routine-forecasting-test-filter-states` at `test-filter-states`.
`filter_state_root` defaults to `filter-states` in production and `test-filter-states` otherwise; the Docker executor binds the repository's local `test-filter-states/`.

```text
<filter_state_root>/mech_nssp_daily/<disease>/
    <filter_state_date>/<LOCATION>/        manifest.toml and parquet tables
```

A forecast resumes the location's newest filter state: the latest `filter_state_date` whose directory holds a `manifest.toml` and whose `version_date` (the NSSP version it was fitted to) is on or before the forecast date.
The manifest is copied last, so a filter state that was only partly copied is not used, and fitting again completes it.
A published filter state is never replaced: to withdraw one, or to refit days it already covers (for example after changing `config.toml`), delete its directory.
Otherwise there is no need to clear old filter states, because the next pre-bake is newer and forecasts resume from it.
Fit a location from one run at a time; two fits publishing the same location and state date at once are not guarded against.

### Pre-baking filter states

Pre-baking is the occasional fit that a week's forecast resumes from.
`fit_mech_nssp_daily_filter_state.py` pre-bakes one location's filter state from the latest NSSP version, loaded the same way the forecast pipelines load it.
That one version's counts are used for three things:

- **The days the filter assimilates.** These are the fully reported days, so the filter state ends on the last of them, a few days before the version's date.
  Each day's reporting fraction is found as described under [The JSON vintage](#the-json-vintage).
- **The initial condition.** It is built from the days before `initialisation_origin` (`config.toml`, 2 October 2024).
- **The weekday effect.** It is estimated from the days before 21 February 2024, the first NSSP version the model was developed on.

The initial condition and the weekday effect use the latest counts for their days, not the counts known on those two dates.
The fit starts on `fit_start` (`config.toml`), or on the first reported day after it if the NSSP review exclusions removed that day.

The fit is asked for an NSSP version date, which in Dagster is the partition.
If the latest NSSP version is older than that, the filter state is fitted to the latest version instead, since the days after it have no data yet.
With `fail_on_stale_data` the fit stops instead.
If a filter state fitted to that version or a later one is already published, the fit does nothing.

The population comes from the shared location table, and the seasonal curve from the climatology table in this directory.

### Forecasting

`MechNSSPDailyPipeline` in `forecast_mech_nssp_daily.py` extends the shared `ForecastPipeline`, with model name `mech_nssp_daily`.
For one location and forecast date it:

1. finds the location's newest saved filter state fitted to an NSSP version dated on or before the forecast date;
2. builds the JSON vintage from the run's daily NSSP counts;
3. runs `resume_forecast.jl` with four threads and a time limit; and
4. leaves `samples.parquet` for the shared figures and Hubverse table.

`samples.parquet` holds forecast dates only, starting on the forecast date.
The run directory also keeps `filter_state.json`, which records the filter state that was resumed, and `resume_diagnostics.toml`.

The forecast starts on the forecast date, and its data run to the day before.
It needs at least one day of data after the filter state's last day to assimilate, so the forecast date must be at least two days after that day.
Leave `n_lookback_days` unset, so that the data loaded reach back to the filter state's last day.

### The JSON vintage

Each reported day carries its count as reported and its reporting fraction $f$.
The fraction comes from the NNH right-truncation distribution for the location, looked up at the NSSP version date: it is the cumulative distribution at the day's age in days before that date, and 1 once the distribution is complete.
The filter state fit finds its reporting fractions the same way.

Recent provisional days are not held back, because the model weights them by their reporting fractions.
Days flagged by the NSSP review exclusions are dropped when the data are loaded, as for every model, and the model treats them as gaps.

### Dagster

Both assets share the `mech_nssp_daily_config` resource, so they agree on `filter_state_root`.
They run for COVID-19 only: a fixed exclusion drops the other diseases selected in `model_base_config` before the per-location tasks are created.
The [CA smoke test](smoke_test/README.md) runs both assets on Azure Batch with the test containers.

  | Asset                          | Group                      | Runs                                                                |
  | ------------------------------ | -------------------------- | ------------------------------------------------------------------- |
  | `mech_nssp_daily_filter_state` | `MechNSSPDailyFilterState` | When launched by hand; the partition is the NSSP version to fit to. |
  | `mech_nssp_daily`              | `MechNSSPDaily`            | With the other E-only models on Wednesdays.                         |

The filter state asset has no automation condition and no sensor, and the forecast asset does not depend on it.
A forecast resumes whichever filter state is newest, so a week without a refit still runs.

- **Filter state fit settings:** `revision_margin_days` and `filter_state_fit_timeout_seconds`.
- **Forecast settings:** `seed`, `timeout_seconds` and `n_lookback_days`.
- **Shared:** `filter_state_root` and `n_threads`.

When forecasting, a location with no published filter state is skipped with a warning.
A filter state root with no filter states for the disease at all is an error: fit the filter states first.

### Pre-baking in production

Pre-bake from the [production Dagster server](https://dagster.apps.edav.ext.cdc.gov/) when the filter states need refreshing, for example after a change to `config.toml`.
Until then, the Wednesday forecasts keep resuming the newest filter state.
Each forecast re-filters every fully reported day since the filter state's last day (`newly_settled_days` in `resume_diagnostics.toml`), so its run time grows as the filter state ages: pre-bake before resumes approach the forecast's `timeout_seconds`.

1. Print the 4-CPU Azure Batch execution config, the one the forecast sensor uses:

   ```bash
   CFA_DAGSTER_ENV=prod uv run python -c 'import yaml; from cfa.stf.routine.dagster.defs.execution import azure_batch_4cpu_execution_config as c; print(yaml.safe_dump({"execution": c.to_run_config()}, sort_keys=False))'
   ```

   A launch from the asset page otherwise runs in the Dagster server's own container, which does not mount the filter state containers.

2. Open `mech_nssp_daily_filter_state` (group `MechNSSPDailyFilterState`), choose **Materialize**, and pick the partition: the NSSP version date to fit to, normally the latest.
   With `fail_on_stale_data`, which is on in production, the fit stops if that day's NSSP version is not out yet.

3. In the Launchpad, scaffold the missing config and replace its `execution` section with the printed one.
   Leave `mech_nssp_daily_config` at its defaults, so that `filter_state_root` is `filter-states`, the mount of `stf-routine-forecasting-prod-filter-states`.
   `model_base_config.locations` selects the locations; the diseases need no change, since only COVID-19 runs.

4. Launch the run.
   Each location is one Batch task, with up to three hours to fit (`filter_state_fit_timeout_seconds`).

5. Check that each location has `mech_nssp_daily/covid/<filter_state_date>/<LOCATION>/manifest.toml` in `stf-routine-forecasting-prod-filter-states`.
   Launch again for any location that failed: locations already fitted to that version do nothing.

The next forecast resumes the new filter states with no further steps.
To refit a version that is already published, first delete its filter state directories, as described under [Saved filter states](#saved-filter-states).

### The climatology table

`indoor_activity_climatology.csv` holds a repeating annual curve of 52 values for each state, DC and the US, with an annual mean of 1.
It is derived from the weekly county-level indoor-activity index of Susswein, Rest and Bansal, [eLife 12:e80466 (2023)](https://doi.org/10.7554/eLife.80466), published under the MIT licence at [bansallab/indoor_outdoor](https://github.com/bansallab/indoor_outdoor): the 2018 and 2019 values, population-weighted from counties to states and averaged over the two years.
The upstream licence notice is in `indoor_activity_climatology.LICENSE`.
Only the filter state fit reads it; a saved filter state carries its location's curve.

### Tests

`just test-mech-nssp-daily mock CA covid` fits a small filter state through `fit_mech_nssp_daily_filter_state.py`, then runs the whole forecast pipeline on it.
