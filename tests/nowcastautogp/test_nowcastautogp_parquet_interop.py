"""Check how Polars reads NowcastAutoGP's Julia-written Parquet samples."""

import datetime as dt
import json
from pathlib import Path

import polars as pl
import pytest

from cfa.stf.routine._paths import NOWCASTAUTOGP_DIR
from cfa.stf.routine.utils.language_utils import run_julia_script

FORECAST_DATES = [
    dt.date(2024, 2, 6),
    dt.date(2024, 2, 7),
]
TRAINING_DATES = [dt.date(2024, 1, 1) + dt.timedelta(days=i) for i in range(36)]
NOWCASTAUTOGP_EXPECTED_DATES = (TRAINING_DATES + FORECAST_DATES) * 2
NOWCASTAUTOGP_EXPECTED_DRAWS = [
    draw for draw in range(1, 3) for _ in range(len(TRAINING_DATES + FORECAST_DATES))
]


def _write_nowcastautogp_input(path: Path) -> None:
    reports = [12.0 + (i % 7) * 0.4 + i * 0.05 for i in range(len(TRAINING_DATES))]
    input_data = {
        "dates": [date.isoformat() for date in TRAINING_DATES],
        "reports": reports,
        "pathogen": "covid",
        "location": "US",
        "target": "nssp",
        "frequency": "daily",
        "ed_visit_type": "pct",
        "forecast_through": FORECAST_DATES[-1].isoformat(),
        "nowcast_dates": [],
        "nowcast_reports": [],
    }
    path.write_text(json.dumps(input_data), encoding="utf-8")


def test_nowcastautogp_samples_parquet_date_is_discovered_by_polars(tmp_path):
    model_fit_dir = tmp_path / "model-fit"
    input_path = tmp_path / "nowcastautogp-input.json"
    _write_nowcastautogp_input(input_path)

    try:
        run_julia_script(
            NOWCASTAUTOGP_DIR / "fit_nowcastautogp.jl",
            [
                f"--json-input={input_path}",
                f"--output-dir={model_fit_dir}",
                "--n-particles=2",
                "--n-mcmc=1",
                "--n-hmc=1",
                "--n-forecast-draws=2",
                "--transformation=percentage",
                "--smc-data-proportion=0.5",
            ],
            executor_flags=[f"--project={NOWCASTAUTOGP_DIR}", "--startup-file=no"],
            function_name="run_nowcastautogp_interop_fixture",
            text=True,
        )
    except FileNotFoundError:
        pytest.skip("julia is not available")

    samples_path = model_fit_dir / "samples.parquet"
    assert samples_path.is_file()
    samples = pl.read_parquet(samples_path)

    assert samples.schema["date"] == pl.Date
    assert samples.schema[".draw"] == pl.Int32
    assert samples["date"].to_list() == NOWCASTAUTOGP_EXPECTED_DATES
    assert samples[".draw"].to_list() == NOWCASTAUTOGP_EXPECTED_DRAWS

    lazy_schema = (
        pl.scan_parquet(samples_path).select(pl.col("date").min()).collect().schema
    )
    assert lazy_schema["date"] == pl.Date
