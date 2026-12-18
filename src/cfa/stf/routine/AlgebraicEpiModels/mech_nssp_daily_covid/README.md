# Mechanistic daily NSSP model

A mechanistic forecast of daily COVID-19 ED visits (NSSP counts), built on the public [`AlgebraicEpiModels`](https://github.com/CDCgov/AlgebraicEpiModels) packages.
Use the [Dagster workflow](#in-the-routine-pipeline) to pre-bake filter states and run forecasts.

## How it runs

1. **Pre-bake occasionally.** Fit the model to settled NSSP reports and save one filter state per location.
2. **Forecast weekly.** Resume the saved state, assimilate newer reports, and publish forecast draws.

The saved state carries the model settings, priors, seasonal curve, weekday effects, and initialisation history.
Each forecast reseeds the engine's random streams.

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

$f_t$ is the expected reported share of the day's final count.
It comes from the location's NNH reporting-delay distribution and is indexed by calendar age at the NSSP vintage date.
Settled days and forecast targets use $f_t = 1$.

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

The weekday multipliers $w_d$ (mean 1) and extra variances $s_d^2$ are estimated once, from counts before the fit starts.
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
  | `resume_forecast.jl`                  | Resumes a saved filter state and writes `samples.parquet`.                                                                             |
  | `fit_filter_state.jl`                 | Fits and saves a filter state.                                                                                                         |
  | `config.toml`                         | The production settings `fit_filter_state.jl` reads. A saved filter state carries the same settings.                                   |
  | `Project.toml`, `Manifest.toml`       | Pinned Julia environment. `ConfigurableEpi` and `AlgebraicEpiMech` are pinned to release `v0.3.4` by URL, subdirectory and tag.        |
  | `smoke_test/`                         | Scripts that run both assets for CA on Azure Batch with the test containers; see its [README](smoke_test/README.md).                   |
  | `indoor_activity_climatology.csv`     | The seasonal curves `fit_filter_state.jl` reads; see [The climatology table](#the-climatology-table).                                  |
  | `fit_mech_nssp_daily_filter_state.py` | The filter state fit: builds the vintaged counts from the latest NSSP data, runs `fit_filter_state.jl` and publishes the filter state. |
  | `forecast_mech_nssp_daily.py`         | The forecast adapter: `MechNSSPDailyPipeline` and its `main()`.                                                                        |
  | `filter_state.py`                     | Publishes a fitted filter state and finds a location's newest one.                                                                     |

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
A published filter state is never replaced: to withdraw one, or to fit again to the same NSSP version, delete its directory.
Old filter states can otherwise stay, because forecasts resume the newest.
Fit a location from one run at a time; two fits publishing the same location and state date at once are not guarded against.

### Pre-baking filter states

A pre-bake refits one location's model from `fit_start` in `config.toml` and saves the filter state through the settled portion of the latest NSSP vintage.
`revision_margin_days` moves the saved endpoint earlier.
Each weekly forecast starts from the saved state, so an older state gives the filter more days to process.

Pre-bake when `config.toml` or the model changes, when the NSSP review changes a day that a filter state has already assimilated, or when forecasts come close to `timeout_seconds`.

In production the Dagster partition must be the latest NSSP version's date, or the stale-data check stops the fit.
A location that already has a filter state fitted to that version is skipped.

### Forecasting

For a manual forecast, materialize `mech_nssp_daily` in Launchpad using the forecast date partition and the [Azure Batch execution config](#pre-baking-in-production).

The asset loads reports from the filter state's first fitted day for revision checks and figures.
It advances through the day before the forecast, skipping observation corrections on days with missing or excluded counts.
A forecast for the day after the saved state's last day starts directly from the restored particles.

`n_lookback_days` is accepted for compatibility.
The saved state determines the history window.

The run writes `samples.parquet` from the forecast date through the last target date.
`filter_state.json` records which state the run resumed, and `resume_diagnostics.toml` records the update and revision checks.

### Dagster

Both assets share the `mech_nssp_daily_config` resource, so they agree on `filter_state_root`.
They run for COVID-19 only: a fixed exclusion drops the other diseases selected in `model_base_config` before the per-location tasks are created.
The [CA smoke test](smoke_test/README.md) runs both assets on Azure Batch with the test containers.

  | Asset                          | Group                      | Runs                                               |
  | ------------------------------ | -------------------------- | -------------------------------------------------- |
  | `mech_nssp_daily_filter_state` | `MechNSSPDailyFilterState` | When launched by hand, on the latest NSSP version. |
  | `mech_nssp_daily`              | `MechNSSPDaily`            | With the other E-only models on Wednesdays.        |

The filter state asset has no automation condition and no sensor, and the forecast asset does not depend on it.
A forecast resumes whichever filter state is newest, so a week without a refit still runs.

- **Filter state fit settings:** `revision_margin_days` and `filter_state_fit_timeout_seconds`.
- **Forecast settings:** `seed` and `timeout_seconds`.
- **Shared:** `filter_state_root` and `n_threads`.

When forecasting, a location with no published filter state is skipped with a warning.
A filter state root with no filter states for the disease at all is an error: fit the filter states first.

### Pre-baking in production

Pre-bake from the [production Dagster server](https://dagster.apps.edav.ext.cdc.gov/) in the cases listed under [Pre-baking filter states](#pre-baking-filter-states).
Until then, the Wednesday forecasts keep resuming the newest filter state.

1. Print the 4-CPU Azure Batch execution config, the one the forecast sensor uses:

   ```bash
   CFA_DAGSTER_ENV=prod uv run python -c 'import yaml; from cfa.stf.routine.dagster.defs.execution import azure_batch_4cpu_execution_config as c; print(yaml.safe_dump({"execution": c.to_run_config()}, sort_keys=False))'
   ```

   A launch from the asset page otherwise runs in the Dagster server's own container, which does not mount the filter state containers.

2. Open `mech_nssp_daily_filter_state` (group `MechNSSPDailyFilterState`), choose **Materialize**, and pick the partition dated the same as the latest NSSP version.
   With `fail_on_stale_data`, which is on in production, the fit stops if the partition is any other date.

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
