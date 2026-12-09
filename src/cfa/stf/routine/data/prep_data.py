import json
import logging
from typing import TYPE_CHECKING

import polars as pl
from cfa.stf.forecasttools import write_tabular

from cfa.stf.routine.utils.prop_utils import append_prop_ed_data

if TYPE_CHECKING:
    from cfa.stf.routine.forecast_run import ForecastRun


def combine_surveillance_data(
    *,
    disease: str,
    nssp_data: pl.DataFrame | None,
    nhsn_data: pl.DataFrame | None,
) -> pl.DataFrame:
    source_frames = []
    if nssp_data is not None:
        source_frames.append(nssp_data.lazy())

    if nhsn_data is not None:
        source_frames.append(
            nhsn_data.lazy()
            .rename({"value": ".value"})
            .with_columns(
                pl.lit("observed_hospital_admissions").alias(".variable"),
            )
        )

    if not source_frames:
        raise ValueError("At least one surveillance data source is required")

    return (
        pl.concat(
            source_frames,
            how="diagonal_relaxed",
        )
        .select(
            "date",
            pl.col("state_abb").alias("geo_value"),
            pl.lit(disease).alias("disease"),
            ".variable",
            ".value",
            "resolution",
        )
        .sort("date", "geo_value", ".variable")
        .collect()
    )


def serialize_data(
    forecast_run: "ForecastRun",
    logger: logging.Logger | None = None,
) -> None:
    logger = logger or logging.getLogger(__name__)
    save_dir = forecast_run.data_dir

    save_dir.mkdir(parents=True, exist_ok=True)

    nssp_data = forecast_run.nssp.data if forecast_run.nssp is not None else None
    nhsn_data = forecast_run.nhsn.data if forecast_run.nhsn is not None else None
    nssp_training_data = (
        nssp_data.lazy()
        .pivot(
            on=".variable",
            on_columns=["observed_ed_visits", "other_ed_visits"],
            index=["date", "state_abb"],
            values=".value",
            maintain_order=True,
        )
        .rename({"state_abb": "geo_value"})
        .collect()
        if nssp_data is not None
        else None
    )
    nhsn_training_data = (
        nhsn_data.lazy()
        .select(
            pl.col("date").alias("weekendingdate"),
            pl.col("state_abb").alias("jurisdiction"),
            pl.col("value").alias("hospital_admissions"),
        )
        .collect()
        if nhsn_data is not None
        else None
    )

    data_for_model_fit = {
        "loc_pop": forecast_run.loc_pop,
        "right_truncation_offset": max(0, forecast_run.right_truncation_offset),
        "nssp_training_data": (
            nssp_training_data.to_dict(as_series=False)
            if nssp_training_data is not None
            else None
        ),
        "nhsn_training_data": (
            nhsn_training_data.to_dict(as_series=False)
            if nhsn_training_data is not None
            else None
        ),
        "nhsn_step_size": (
            forecast_run.nhsn.step_size if forecast_run.nhsn is not None else None
        ),
        "nssp_step_size": (
            forecast_run.nssp.step_size if forecast_run.nssp is not None else None
        ),
    }

    with open(save_dir / "data_for_model_fit.json", "w") as json_file:
        json.dump(data_for_model_fit, json_file, default=str)

    combined_data = combine_surveillance_data(
        disease=forecast_run.disease,
        nssp_data=nssp_data,
        nhsn_data=nhsn_data,
    )
    if forecast_run.nssp is not None:
        combined_data = append_prop_ed_data(combined_data)

    logger.info(f"Saving {forecast_run.loc} to {save_dir}")

    write_tabular(combined_data, save_dir / "combined_data.tsv")
