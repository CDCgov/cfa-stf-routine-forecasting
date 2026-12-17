script_packages <- c(
  "dplyr",
  "tidyr",
  "tibble",
  "readr",
  "stringr",
  "fs",
  "fable",
  "glue",
  "argparser",
  "rlang",
  "stfroutineforecasting",
  "forecasttools",
  "urca"
)

## load in packages without messages
purrr::walk(script_packages, \(pkg) {
  suppressPackageStartupMessages(
    library(pkg, character.only = TRUE)
  )
})


#' Fit and Forecast Time Series Data
#'
#' This function fits a combination ensemble model to the training data and
#' generates forecast samples for a specified number of days.
#'
#' @details
#' Missing dates and counts are filled by linear interpolation on the
#' log(count + 1) scale. At the ends of the series, the nearest observed count
#' is carried forward or backward.
#'
#' @param data A data frame containing only the training time series data.
#' @param n_forecast_days An integer specifying the number of days to forecast.
#' Default is 28.
#' @param n_samples An integer specifying the number of forecast samples to
#' generate. Default is 2000.
#' @param target_col A string specifying the name of the target column in the
#' data. Default is "ed_visits".
#' @param output_col A string specifying the name of the output column for the
#' forecasted values. Default is "other_ed_visits".
#
#' @return A tibble containing the forecast samples with columns for date,
#' draw number, and forecasted values.
fit_and_forecast_ensemble <- function(
  data,
  n_forecast_days = 28,
  n_samples = 2000,
  target_col = "ed_visits",
  output_col = "other_ed_visits"
) {
  forecast_horizon <- glue::glue("{n_forecast_days} days")
  target_sym <- rlang::sym(target_col)

  offset <- 1

  series <- data |>
    as_tsibble(index = date) |>
    tsibble::fill_gaps()
  counts <- series[[target_col]]
  missing <- is.na(counts)
  if (all(missing)) {
    stop(glue::glue("All training values of {target_col} are missing"))
  }
  if (any(missing)) {
    observed <- counts[!missing]
    if (length(observed) == 1L) {
      series[[target_col]][missing] <- observed
    } else {
      interpolated <- stats::approx(
        x = series$date[!missing],
        y = log(observed + offset),
        xout = series$date[missing],
        rule = 2
      )$y
      series[[target_col]][missing] <- exp(interpolated) - offset
    }
  }

  fit <- series |>
    model(
      comb_model = combination_ensemble(
        ETS(
          log(!!target_sym + !!offset) ~
            trend(
              method = c("N", "M", "A")
            )
        ),
        ARIMA(log(!!target_sym + !!offset))
      )
    )

  forecast_samples <- fit |>
    generate(h = forecast_horizon, times = n_samples) |>
    as_tibble() |>
    mutate(
      !!output_col := pmax(.data$.sim, 0), # clip values
      .draw = as.integer(.data$.rep)
    ) |>
    select("date", ".draw", all_of(output_col))

  if (
    !all(is.finite(forecast_samples[[output_col]])) ||
      any(forecast_samples[[output_col]] < 0)
  ) {
    stop(glue::glue("Non-finite or negative count forecast for {output_col}"))
  }

  forecast_samples
}

main <- function(
  model_dir,
  n_forecast_days = 28,
  n_samples = 2000
) {
  training_data <- stfroutineforecasting::load_training_data(
    model_dir,
    "combined_data"
  )

  target_and_other_data <- training_data$data
  geo_value <- training_data$geo_value
  disease <- training_data$disease
  resolution <- training_data$resolution

  ## Fit and forecast other (non-target-disease) ED visits using a combination
  ## ensemble model
  fable_e_other <- fit_and_forecast_ensemble(
    target_and_other_data,
    n_forecast_days,
    n_samples,
    target_col = "other_ed_visits",
    output_col = "other_ed_visits"
  )

  fable_e_other_forecast <-
    fable_e_other |>
    stfroutineforecasting::format_timeseries_output(
      geo_value = geo_value,
      disease = disease,
      resolution = resolution,
      output_type_id = ".draw"
    )

  # Save the forecast
  write_tabular(
    fable_e_other_forecast,
    path(
      model_dir,
      "samples",
      ext = "parquet"
    )
  )
}


p <- arg_parser(
  "Forecast other (non-target-disease) ED visits for a given location."
) |>
  add_argument(
    "--model-dir",
    help = "Directory containing the model data and output."
  ) |>
  add_argument(
    "--n-forecast-days",
    help = "Number of days to forecast.",
    default = 28L
  ) |>
  add_argument(
    "--n-samples",
    help = "Number of samples to generate.",
    default = 2000L
  )

argv <- parse_args(p)
model_dir <- path(argv$model_dir)
n_forecast_days <- argv$n_forecast_days
n_samples <- argv$n_samples


main(
  model_dir,
  n_forecast_days = n_forecast_days,
  n_samples = n_samples
)
