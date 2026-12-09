"""Resume the saved CA COVID filter state through Dagster and Azure Batch."""

from run_prebake import launch

if __name__ == "__main__":
    raise SystemExit(launch("mech_nssp_daily", __doc__))
