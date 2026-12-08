"""Forecast with the mechanistic daily NSSP model by resuming a saved filter state.

This is the cheap, weekly half of the work. The model is not fitted here: the
newest filter state published by `fit_mech_nssp_daily_filter_state` is loaded, advanced over
the days reported since it was fitted, and forecast from. Nothing is written
back to the filter state.

`MechNSSPDailyPipeline` plugs that into the shared `ForecastPipeline` lifecycle,
which loads the data, writes the common inputs and turns the forecast draws into
the standard figures and Hubverse table.
"""

import datetime as dt
import json
import logging
import math
import tomllib
from pathlib import Path

from cfa.stf.data import get_nnh_right_truncation_pmf

from cfa.stf.routine._paths import MECH_NSSP_DAILY_DIR
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid.filter_state import (
    DEFAULT_FILTER_STATE_PREFIX,
    SavedFilterState,
    resolve_filter_state,
)
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid.prep_mech_nssp_daily_data import (
    convert_to_mech_nssp_daily_json,
)
from cfa.stf.routine.data.data_access import ForecastSourceName
from cfa.stf.routine.forecast_pipeline import ForecastPipeline
from cfa.stf.routine.forecast_run import ForecastRun
from cfa.stf.routine.run_storage import write_json
from cfa.stf.routine.utils.language_utils import run_julia_script

_RESUME_SCRIPT = MECH_NSSP_DAILY_DIR / "resume_forecast.jl"
MODEL_NAME = "mech_nssp_daily"


def run_mech_nssp_daily_forecast(
    json_input_path: Path,
    model_dir: Path,
    *,
    filter_state_dir: Path,
    n_threads: int | str = 4,
    seed: int | None = None,
    timeout_seconds: float | None = 3600,
) -> None:
    """Resume a saved filter state on one vintage and write the forecast draws."""
    model_dir.mkdir(parents=True, exist_ok=True)
    args = [
        f"--filter-state-dir={filter_state_dir}",
        f"--json-input={json_input_path}",
        f"--output-dir={model_dir}",
    ]
    if seed is not None:
        args.append(f"--seed={seed}")
    run_julia_script(
        _RESUME_SCRIPT,
        args,
        executor_flags=[
            f"--project={MECH_NSSP_DAILY_DIR}",
            f"--threads={n_threads}",
        ],
        function_name="run_mech_nssp_daily_forecast",
        capture_output=True,
        timeout=timeout_seconds,
    )


class MechNSSPDailyPipeline(ForecastPipeline):
    """Single-location pipeline for the mechanistic daily NSSP model.

    The model is not fitted here. A saved filter state, fitted by
    `fit_mech_nssp_daily_filter_state`, is read from ``filter_state_root``, advanced over the
    days reported since, and forecast from.
    """

    def __init__(
        self,
        *,
        filter_state_root: Path | str,
        result_set: str,
        filter_state_prefix: str = DEFAULT_FILTER_STATE_PREFIX,
        n_threads: int | str = 4,
        seed: int | None = None,
        timeout_seconds: float | None = 3600,
        reporting_delay_pmf: list[float] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.filter_state_root = str(filter_state_root)
        self.result_set = result_set
        self.filter_state_prefix = filter_state_prefix
        self.n_threads = n_threads
        self.seed = seed
        self.timeout_seconds = timeout_seconds
        self.reporting_delay_pmf = reporting_delay_pmf

    @property
    def model_name(self) -> str:
        return MODEL_NAME

    @property
    def sources(self) -> set[ForecastSourceName]:
        return {"nssp"}

    def resolve_filter_state(self) -> SavedFilterState:
        """Find the saved filter state this location's forecast date can resume."""
        return resolve_filter_state(
            self.filter_state_root,
            loc=self.loc,
            disease=self.disease,
            result_set=self.result_set,
            prefix=self.filter_state_prefix,
            forecast_date=self.requested_window.forecast_date,
        )

    def validate_configuration(self) -> None:
        if self.timeout_seconds is not None and (
            not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0
        ):
            raise ValueError("timeout_seconds must be finite and positive, or None")
        if isinstance(self.n_threads, int) and self.n_threads < 1:
            raise ValueError("n_threads must be at least 1")

        state = self.resolve_filter_state()
        window = self.requested_window
        first_new_day = state.filter_state_date + dt.timedelta(days=1)
        if window.forecast_date <= first_new_day:
            raise ValueError(
                f"The saved filter state for {self.loc} already runs through "
                f"{state.filter_state_date}; forecast date {window.forecast_date} leaves no "
                "new day to assimilate."
            )
        if window.min_allowed_training_date > first_new_day:
            needed = (window.forecast_date - first_new_day).days
            raise ValueError(
                f"n_lookback_days={window.n_lookback_days} starts the data after "
                f"{first_new_day}, the first day the saved filter state for {self.loc} has "
                f"not seen. Use at least {needed}, or None."
            )
        last_forecast_day = window.forecast_date + dt.timedelta(days=state.n_ahead - 1)
        if window.forecast_through > last_forecast_day:
            raise ValueError(
                f"The saved filter state for {self.loc} forecasts {state.n_ahead} days, to "
                f"{last_forecast_day}, short of forecast_through="
                f"{window.forecast_through}."
            )

    def prepare_model_artifacts(self, run: ForecastRun) -> None:
        state = self.resolve_filter_state()
        self.logger.info(
            "Resuming the saved filter state at %s (through %s).",
            state.filter_state_dir,
            state.filter_state_date,
        )
        write_json(
            run.model_dir / "filter_state.json",
            {
                "filter_state_dir": state.filter_state_dir,
                "filter_state_date": state.filter_state_date,
                "provenance": state.provenance,
            },
        )
        reporting_delay_pmf = self.reporting_delay_pmf
        if reporting_delay_pmf is None:
            if run.nssp is None:
                raise ValueError("The forecast run does not contain NSSP data")
            # The distribution describes the NSSP vintage, so look it up as of that date.
            vintage_date = run.nssp.freshness.selected_version_date
            reporting_delay_pmf = get_nnh_right_truncation_pmf(
                state_abb=run.loc,
                disease=run.disease,
                as_of=vintage_date,
                reference_date=vintage_date,
            )
        convert_to_mech_nssp_daily_json(
            forecast_run=run,
            reporting_delay_pmf=reporting_delay_pmf,
            filter_state_date=state.filter_state_date,
            logger=self.logger,
        )

    def run_model(self, run: ForecastRun) -> None:
        time_limit = (
            "no time limit"
            if self.timeout_seconds is None
            else f"a {self.timeout_seconds}-second time limit"
        )
        self.logger.info(
            "Resuming the mechanistic NSSP forecast with %s...", time_limit
        )
        run_mech_nssp_daily_forecast(
            json_input_path=run.model_dir / f"{run.model_name}_input.json",
            model_dir=run.model_dir,
            # The filter state the input was built against, not whichever is newest now.
            filter_state_dir=Path(
                json.loads((run.model_dir / "filter_state.json").read_text())[
                    "filter_state_dir"
                ]
            ),
            n_threads=self.n_threads,
            seed=self.seed,
            timeout_seconds=self.timeout_seconds,
        )
        with (run.model_dir / "resume_diagnostics.toml").open("rb") as file:
            diagnostics = tomllib.load(file)
        self.logger.info("Resume diagnostics: %s", diagnostics)
        if diagnostics["overlap_days_revised"] > 0:
            self.logger.warning(
                "%s of the %s days the saved filter state had already assimilated now "
                "report a different count; the filter state was fitted to data that have "
                "since been revised.",
                diagnostics["overlap_days_revised"],
                diagnostics["overlap_days_compared"],
            )


def main(
    disease: str,
    forecast_date: dt.date,
    loc: str,
    output_dir: Path | str,
    n_lookback_days: int | None,
    filter_state_root: Path | str,
    result_set: str,
    filter_state_prefix: str = DEFAULT_FILTER_STATE_PREFIX,
    exclude_last_n_days: int = 0,
    n_threads: int | str = 4,
    seed: int | None = None,
    reporting_delay_pmf: list[float] | None = None,
    fail_on_stale_data: bool = False,
    logger: logging.Logger | None = None,
    timeout_seconds: float | None = 3600,
) -> None:
    """Run the complete mechanistic daily NSSP pipeline for one location."""
    if logger is None:
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)

    MechNSSPDailyPipeline(
        disease=disease,
        loc=loc,
        output_dir=output_dir,
        n_lookback_days=n_lookback_days,
        exclude_last_n_days=exclude_last_n_days,
        filter_state_root=filter_state_root,
        result_set=result_set,
        filter_state_prefix=filter_state_prefix,
        logger=logger,
        forecast_date=forecast_date,
        fail_on_stale_data=fail_on_stale_data,
        n_threads=n_threads,
        seed=seed,
        reporting_delay_pmf=reporting_delay_pmf,
        timeout_seconds=timeout_seconds,
    ).execute()
