import datetime as dt
import pickle
from pathlib import Path
from typing import TYPE_CHECKING

import arviz as az
import cfa.stf.forecasttools as ft
import jax
import numpy as np
import polarbayes as pb
import polars as pl
import polars.selectors as cs
from pyrenew_multisignal.hew import (
    PyrenewHEWData,
    flags_from_pyrenew_model_name,
)

from cfa.stf.routine.pyrenew_hew.utils import build_pyrenew_hew_model_from_dir

if TYPE_CHECKING:
    from xarray import DataTree


def _build_forecast_data_through(
    data: PyrenewHEWData,
    forecast_through: dt.date,
    *,
    include_epiweekly: bool,
) -> PyrenewHEWData:
    """Extend model data far enough to include the requested final target date."""
    last_data_date = data.last_data_date_overall.astype(dt.date)
    n_forecast_points = (forecast_through - last_data_date).days
    if n_forecast_points <= 0:
        raise ValueError(
            "forecast_through must be after the final training date; got "
            f"{forecast_through} and {last_data_date}"
        )

    if include_epiweekly:
        if forecast_through.weekday() != 5:
            raise ValueError(
                "forecast_through must be an MMWR week-ending Saturday when "
                "forecasting hospital admissions"
            )
        # PyrenewHEWData derives the number of weekly points by flooring the
        # inclusive daily spine length. Six padding days ensure its final weekly
        # point reaches the requested Saturday for every possible spine start day.
        n_forecast_points += 6

    return data.to_forecast_data(n_forecast_points)


def _assign_calendar_dates(
    idata: "DataTree", data: PyrenewHEWData, forecast_data: PyrenewHEWData
) -> list[str]:
    """Date the predictive grid and retained observations and return forecast variables."""
    predictive = idata["posterior_predictive"]
    forecast_starts = forecast_data.first_data_dates
    predictive_dates = {}
    for variable, signal, step_days in (
        ("observed_ed_visits", "ed_visits", data.nssp_step_size),
        ("observed_hospital_admissions", "hospital_admissions", data.nhsn_step_size),
        ("site_level_log_ww_conc", "wastewater", data.nwss_step_size),
    ):
        dim = f"{variable}_time"
        n = predictive.sizes.get(dim)
        if n is not None:
            step = np.timedelta64(step_days, "D")
            predictive_dates[dim] = forecast_starts[signal] + np.arange(n) * step
    predictive.dataset = predictive.dataset.assign_coords(predictive_dates)

    observed_dates = {}
    if data.nssp_training_data is not None:
        observed_dates["observed_ed_visits_time"] = data.nssp_training_data[
            "date"
        ].to_numpy()
    if data.nhsn_training_data is not None:
        observed_dates["observed_hospital_admissions_time"] = data.nhsn_training_data[
            "weekendingdate"
        ].to_numpy()

    for name in ("observed_data", "log_likelihood"):
        if name in idata:
            group = idata[name]
            group.dataset = group.dataset.assign_coords(
                {
                    dim: dates
                    for dim, dates in observed_dates.items()
                    if dim in group.sizes
                }
            )

    return [dim.removesuffix("_time") for dim in predictive_dates]


def generate_and_save_predictions(
    model_run_dir: str | Path,
    model_name: str,
    forecast_through: dt.date,
    predict_ed_visits: bool = False,
    predict_hospital_admissions: bool = False,
    predict_wastewater: bool = False,
    rng_key: int | None = None,
) -> None:
    if rng_key is None:
        rng_key = np.random.randint(0, 10000)
    if isinstance(rng_key, int):
        rng_key = jax.random.key(rng_key)
    else:
        raise ValueError(
            "rng_key must be an integer with which to seed `jax.random.key`"
        )
    model_run_dir = Path(model_run_dir)
    model_dir = Path(model_run_dir, model_name)
    if not model_dir.exists():
        raise FileNotFoundError(f"The directory {model_dir} does not exist.")
    mcmc_output_dir = model_dir / "mcmc_output"
    mcmc_output_dir.mkdir(parents=True, exist_ok=True)

    my_data = PyrenewHEWData.from_json(
        json_file_path=Path(model_dir) / "data" / "data_for_model_fit.json",
        **flags_from_pyrenew_model_name(model_name),
    )

    my_model = build_pyrenew_hew_model_from_dir(
        model_dir,
        **flags_from_pyrenew_model_name(model_name),
    )

    my_model._init_model(1, 1)
    fresh_sampler = my_model.mcmc.sampler

    with open(
        model_dir / "posterior_samples.pickle",
        "rb",
    ) as file:
        my_model.mcmc = pickle.load(file)

    my_model.mcmc.sampler = fresh_sampler
    forecast_data = _build_forecast_data_through(
        my_data,
        forecast_through,
        include_epiweekly=predict_hospital_admissions,
    )

    posterior_predictive = my_model.posterior_predictive(
        data=forecast_data,
        rng_key=rng_key,
        sample_ed_visits=predict_ed_visits,
        sample_hospital_admissions=predict_hospital_admissions,
        sample_wastewater=predict_wastewater,
    )

    idata = az.from_numpyro(my_model.mcmc, posterior_predictive=posterior_predictive)

    ft.arviz.replace_all_dim_suffix(idata, ["time", "site_id"], inplace=True)
    predictive_vars = _assign_calendar_dates(idata, my_data, forecast_data)

    # Save one netcdf for reloading
    idata.to_netcdf(
        str(mcmc_output_dir / "original_inference_data.nc"), engine="h5netcdf"
    )
    ft.arviz.prune_chains_by_rel_diff(idata, rel_diff_thresh=0.9, inplace=True)

    idata.to_netcdf(str(mcmc_output_dir / "inference_data.nc"), engine="h5netcdf")

    time_columns = cs.ends_with("_time")
    (
        pb.gather_draws(
            idata,
            group="posterior_predictive",
            var_names=predictive_vars,
        )
        .lazy()
        .with_columns(date=pl.coalesce(time_columns))
        .rename({"site_level_log_ww_conc_site_id": "lab_site_index"}, strict=False)
        .filter(pl.col("date").cast(pl.Date) <= forecast_through)
        .drop(time_columns)
        .sink_parquet(mcmc_output_dir / "tidy_posterior_predictive.parquet")
    )

    return None
