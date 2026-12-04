# Mechanistic daily NSSP model

A mechanistic forecast of daily COVID-19 ED visits (NSSP counts), built on the public [`AlgebraicEpiModels`](https://github.com/CDCgov/AlgebraicEpiModels) packages.
This directory holds the Julia model, its two entry points and the Python code that runs both in routine forecasting; see [In the routine pipeline](#in-the-routine-pipeline).

## How it runs

Fitting this model from the start of its history is expensive, and advancing a fitted model by a week is cheap.
So the work is split in two:

1. **Fit occasionally ("pre-baking").** `fit_state.jl` fits the model to the fully reported ("settled") days of one report vintage and saves the filter state as a directory of parquet tables plus a `manifest.toml`, one per location.
   The critical part of getting this correct is not pre-baking on data that then gets heavily revised in future data issues.
2. **Resume every week.** `resume_forecast.jl` loads a saved state, takes the latest data vintage, advances the filter with its expected counts scaled to the latest nowcast backfill estimates, and forecasts.
   It writes nothing back to the stored filter state because we expect the most recent data to be revised.

Both halves run in this repository, on the same NSSP feed.

A filter state carries everything needed to rebuild its model: the model configuration, priors, the location's seasonal curve, the weekday effect and the data its initial condition came from.
`resume_forecast.jl` therefore needs only the state directory and the new data.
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
It is below 1 only on the provisional days before a report date; on settled days and forecast days it is 1.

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
- A forecast draws from the weighted mixture of the grid members, with weights $\pi_k$ on the grid values $R_0^{(k)}$:

```math
p\bigl(y_{t+h} \mid y_{1:t}\bigr) =
\sum_{k=1}^{41} \pi_k\; p\bigl(y_{t+h} \mid y_{1:t},\; R_0 = R_0^{(k)}\bigr)
```

All of this lives in the `ConfigurableEpi` package; `runner.jl` only prepares data and calls it.

## Files

  | File                               | Purpose                                                                                                                         |
  | ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
  | `model.jl`                         | The model: configuration schema, default priors, learned parameters and `build_model`.                                          |
  | `runner.jl`                        | Data preparation, `fit_state` and `resume_forecast`.                                                                            |
  | `resume_forecast.jl`               | Command line: state directory plus one vintage (JSON) to `samples.parquet`. The entry point this repository runs.               |
  | `fit_state.jl`                     | Command line: reporting triangle (CSV) to state directory.                                                                      |
  | `config.toml`                      | The production settings `fit_state.jl` reads. A saved state carries the same settings.                                          |
  | `Project.toml`, `Manifest.toml`    | Pinned Julia environment. `ConfigurableEpi` and `AlgebraicEpiMech` are pinned to release `v0.3.3` by URL, subdirectory and tag. |
  | `test/`                            | A smoke test on a synthetic reporting triangle: the model builds and filters, and a state is fitted, saved and resumed.         |
  | `indoor_activity_climatology.csv2` | The seasonal curves `fit_state.jl` reads; see [The climatology table](#the-climatology-table).                                  |
  | `fit_mech_nssp_daily_state.py`     | The state fit: builds the reporting triangle from NSSP vintages, runs `fit_state.jl` and publishes the state.                   |
  | `forecast_mech_nssp_daily.py`      | The forecast adapter: `MechNSSPDailyPipeline` and its `main()`.                                                                 |
  | `state.py`                         | Publishes a fitted state and finds a location's newest one.                                                                     |
  | `prep_mech_nssp_daily_data.py`     | Builds the JSON vintage from a forecast run's NSSP data.                                                                        |

## In the routine pipeline

Two Dagster assets run the model, one for each half of the work.
Both read NSSP counts from the comprehensive NSSP gold dataset, so a state and the forecasts resumed from it see the same feed.

### Saved states

States are kept under a state root, which is the shared output directory (`output` in production, `test-output` otherwise) unless `state_root` says otherwise:

```text
<state_root>/mech-states/mech_nssp_daily/<disease>/<result_set>/
    latest/<LOCATION>.json                 pointer to the newest state
    states/<state_date>/<LOCATION>/        manifest.toml and parquet tables
```

A published state is never replaced, and a location's pointer only moves to a later state date.
To refit days that already have a state, for example after changing `config.toml`, use a new `result_set`.

### Fitting states

`fit_mech_nssp_daily_state.py` fits one location's state from the newest NSSP version published on or before a report date.
It builds the reporting triangle `fit_state.jl` reads from up to three vintages:

- **The report vintage** supplies the days the state assimilates.
  The state ends on the last fully reported day, a few days before the report date.
- **The `initialisation_origin` vintage** (`config.toml`, 2 October 2024) supplies the history the model's initial condition is built from.
- **The weekday-effect vintage** (21 February 2024, the first report date the model was developed on) supplies the counts the weekday effect is estimated from.

Each of the two earlier vintages takes the NSSP version published on that date or in the six days before it.
Where the feed holds no such version, the vintage is rebuilt from the report vintage's counts for the days before it, treated as fully reported.
The log says which was used.

Days in a real vintage get reporting fractions as described under [The JSON vintage](#the-json-vintage), from the distribution looked up at that vintage's date.
If no distribution is recorded that far back, the report date's is used, with a warning.

If the newest NSSP version is older than the report date asked for, the state is fitted to that version's date, so that days with no data yet are not taken for settled gaps.
With `fail_on_stale_data` the fit stops instead.
If a state fitted to that vintage or a later one is already published, the fit does nothing.

The population comes from the shared location table, and the seasonal curve from the climatology table in this directory.

### Forecasting

`MechNSSPDailyPipeline` in `forecast_mech_nssp_daily.py` extends the shared `ForecastPipeline`, with model name `mech_nssp_daily`.
For one location and forecast date it:

1. finds the location's newest saved state, by its pointer or, without one, the newest state directory holding a manifest;
2. builds the JSON vintage from the run's daily NSSP counts;
3. runs `resume_forecast.jl` with four threads and a time limit; and
4. leaves `samples.parquet` for the shared figures and Hubverse table.

`samples.parquet` holds forecast dates only, starting on the forecast date.
The run directory also keeps `state.json`, which records the state that was resumed, and `resume_diagnostics.toml`.

The forecast date must be at least two days after the state's last day, and the data loaded must reach back to the day after it.
Leave `n_lookback_days` unset to load the full history.
The older the state, the more days each forecast has to assimilate first.

### The JSON vintage

Each reported day carries its count as reported and its reporting fraction $f$.
The fraction comes from the NNH right-truncation distribution for the location, looked up at the NSSP vintage date: it is the cumulative distribution at the day's age in days before that vintage, and 1 once the distribution is complete.
The state fit prepares its vintages the same way.
`report_date` is the forecast date.

Nothing is held back from the model: `exclude_last_n_days` defaults to 0 for this model, because it weights the provisional tail by its reporting fractions.

### Dagster

Both assets run for COVID-19 only and share the `mech_nssp_daily_config` resource, so they agree on `result_set` and `state_root`.

  | Asset                   | Group                | Runs                                                     |
  | ----------------------- | -------------------- | -------------------------------------------------------- |
  | `mech_nssp_daily_state` | `MechNSSPDailyState` | When launched by hand; the partition is the report date. |
  | `mech_nssp_daily`       | `MechNSSPDaily`      | With the other E-only models on Wednesdays.              |

The state asset has no automation condition and no sensor, and the forecast asset does not depend on it.
A forecast resumes whichever state is newest, so a week without a refit still runs.

- **State fit settings:** `revision_margin_days` and `state_fit_timeout_seconds`.
- **Forecast settings:** `seed`, `timeout_seconds`, `n_lookback_days` and `exclude_last_n_days`.
- **Shared:** `result_set`, `state_root`, `state_prefix` and `n_threads`.

When forecasting, a location with no published state is skipped with a warning.
A result set with no states at all is an error: fit the states first.

### The climatology table

`indoor_activity_climatology.csv2` holds a repeating annual curve of 52 values for each state, DC and the US, with an annual mean of 1.
It is derived from the weekly county-level indoor-activity index of Susswein, Rest and Bansal, [eLife 12:e80466 (2023)](https://doi.org/10.7554/eLife.80466), published under the MIT licence at [bansallab/indoor_outdoor](https://github.com/bansallab/indoor_outdoor): the 2018 and 2019 values, population-weighted from counties to states and averaged over the two years.
Only the state fit reads it; a saved state carries its location's curve.

### Tests

`just test-mech-nssp-daily mock CA covid` fits a small state through `fit_mech_nssp_daily_state.py`, then runs the whole forecast pipeline on it.
`just test-mech-nssp-daily-julia` runs the Julia tests in `test/`.
