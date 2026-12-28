# CA COVID smoke test on Azure Batch

Run these commands from the repository root on a CFA VAP VM with Azure access to create a Batch pool, submit Dagster runs, and read the test containers.
The container image for the checked-out branch must already be built and pushed to Azure Container Registry.
To pre-bake filter states for production, see [Pre-baking in production](../README.md#pre-baking-in-production) instead.

```bash
smoke_dir=src/cfa/stf/routine/AlgebraicEpiModels/mech_nssp_daily_covid/smoke_test

uv run --locked python "$smoke_dir/setup_test_pool.py" &&
    uv run --locked python "$smoke_dir/run_prebake.py" &&
    uv run --locked python "$smoke_dir/run_warm_start.py"
```

The setup script creates `stf-mech-nssp-smoke-ca` with the VM size of `stf-routine-4cpu`, the output and filter-state mounts, and autoscaling capped at one node.
It skips creation if the pool already exists.
Pass the same `--pool-name` to all three scripts to use a different pool.
The pool scales down when idle, so a run may wait for a node and an image pull.

Wait for the pre-bake to succeed before running the warm start.
Both scripts select CA, COVID-19, and the latest Dagster daily partition.
If CA already has a filter state fitted to the latest NSSP version, the pre-bake does nothing.
To force a new fit, first delete that filter state's directory from `stf-routine-forecasting-test-filter-states`.

- The pre-bake writes `manifest.toml` and Parquet files under `mech_nssp_daily/covid/<filter_state_date>/CA/` in `stf-routine-forecasting-test-filter-states`.
- The warm start writes `filter_state.json`, `resume_diagnostics.toml`, and `samples.parquet` under `<forecast_date>_forecasts/<execution>/CA/covid/mech_nssp_daily/` in `stf-routine-forecasting-test-output`.
  Check `filter_state.json` for the saved state it resumed.
