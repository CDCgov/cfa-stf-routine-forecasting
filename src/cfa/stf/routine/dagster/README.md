# Routine forecasting in Dagster

The graph contains 11 materializable assets: three PyRenew builder models, two Fable models, NowcastAutoGP, four PyRenew/Fable fusions, and batch postprocessing.
Model implementations remain callable without Dagster.

## Configuration

All models use `model_base_config` for locations, diseases, location lookback overrides, and `fail_on_stale_data`.
The latter defaults to true in production.
An omitted location override preserves a model's lookback; explicit `null` selects all supported history.
Output roots belong to `output_config`, not location overrides.

The restored resource key is `pyrenew_config`.
Its old sampling field names map to the builder entrypoint:

  | Field             | Development | Production | Meaning                                                        |
  | ----------------- | ----------- | ---------- | -------------------------------------------------------------- |
  | `n_lookback_days` | 150         | 150        | Allowed training lookback; null uses all supported history     |
  | `n_warmup`        | 200         | 1000       | Warmup iterations per chain (`num_warmup`)                     |
  | `n_samples`       | 200         | 500        | Sampling iterations per chain (`num_samples`), before thinning |
  | `n_chains`        | 2           | 4          | Number of MCMC chains                                          |
  | `rng_key`         | 12345       | 12345      | Integer seed passed to the shared inference helper             |
  | `chain_method`    | sequential  | sequential | Chain execution method                                         |
  | `thinning`        | 1           | 1          | NumPyro sampling thinning                                      |

`max_tree_depth` and `target_accept_prob` optionally override NUTS defaults.
`ed_reporting_cutoff_date` optionally supplies an ISO date for E/HE; H ignores this ED-specific setting.
Otherwise the cutoff is the selected NSSP version date minus one day.
Priors and initialization remain defined by the builder/PyRenew; there is no legacy priors-file or additional-signal setting.

With default thinning, PyRenew retains 400 development or 2000 production draws, matching Fable.
Warmup is discarded and is independent of fusion draw counts.
When overriding sampling settings, coordinate Fable's `n_samples` with the actual retained PyRenew draw count.
Each fusion requires identical draw-ID sets and full forecast coverage; mismatches raise errors instead of silently dropping draws.

Sequential chains are portable to a single JAX device.
Parallel chains require at least `n_chains` local devices configured before worker startup (for CPU, this can be configured with `XLA_FLAGS=--xla_force_host_platform_device_count=N`).
The adapter rejects an undersized parallel device configuration.
`vectorized` execution is also available.
Location/disease tasks remain independently scheduled.

Example development resource configuration, with all unspecified defaults retained:

```yaml
resources:
  model_base_config:
    config:
      config_overrides:
        - location: CA
          n_lookback_days: 120
  pyrenew_config:
    config:
      n_warmup: 200
      n_samples: 200
      n_chains: 2
      rng_key: 12345
      chain_method: sequential
  fable_e_other_config:
    config:
      n_samples: 400
  output_config:
    config:
      output_basedir: test-output/pyrenew-builder
```

## Dependencies and execution

`pyrenew_h` depends on `nhsn_hrd_prelim`; `pyrenew_e` on `comprehensive_nssp_gold`; `pyrenew_he` on both.
These are ordering and automation dependencies, not serialized surveillance payloads.
The pipeline loads surveillance directly.
In particular, the NHSN loader selects the latest preliminary or final release independently of the preliminary-release trigger, and records its choice.
Confirm external asset names against the production code locations before deployment.

The models retain the Wednesday automation condition in America/New_York and daily forecast-date partitions.
Historical backfills remain unsupported.
E and HE retain their original run-selection tags.
The `Pyrenew` sensor uses the existing 4-CPU Azure Batch execution configuration and defaults to stopped.
The `Fusion` sensor uses the 2-CPU configuration and defaults to running, as before removal.
Registering definitions locally does not activate or deploy production sensors.

The `end_to_end` job selects Fable, Pyrenew, NowcastAutoGP, Fusion, and Postprocess.
The executor and container/storage configuration remain shared with other models.

## Fusion and publication

The four fusion assets pair E or HE with daily or epiweekly Fable.
Weekly recipes aggregate PyRenew's daily disease counts over complete Sunday–Saturday weeks; hospital counts do not enter these fusions.
Each pair computes `disease / (disease + other)` by matching trajectory IDs across dates.
Matching IDs specify a pairing of independent model trajectories, not a joint fit.

Fusion and postprocessing use `eager_with_any_input` so partial suites can progress.
The fusion runner discovers actual completed input pairs from storage, even across separate executions.
An asset tick with no pairs logs that no fusion was produced.
Missing or nonfinite proportions produce a `_SKIPPED` outcome; structural input errors such as incompatible draws fail the run.
Successful publication writes `_COMPLETE`.
No convergence acceptance threshold or chain pruning is applied.

All runs share `output_config.output_basedir`: `test-output/pyrenew-builder` in development and `output` in production, unless explicitly overridden.
Artifacts use `<root>/<forecast-date>_forecasts/<execution>/<location>/<disease>/<model>/`.
Discovery selects the latest completed/skipped outcomes for each model and pair.
Postprocessing writes combined tables, plots, and `00_summary/sources.tsv` into its execution directory.
A replaced source makes its old fusion stale; rerun the fusion before including it in summaries.
Paths shared across branches or developers share discoverable outputs; use a separate root for incompatible implementations.

## Validation

`uv run pytest tests/test_dagster_model_config.py tests/test_dagster_automation.py` checks the definitions, configuration forwarding, discovery, and automation without launching cloud jobs.
See [the test guide](../../../../../tests/README.md) for builder and connected integration runs, including 200-warmup development tests.
