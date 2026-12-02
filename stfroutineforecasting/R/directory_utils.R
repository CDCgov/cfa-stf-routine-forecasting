#' Canonical disease names
#'
#' Disease identifiers used in directory paths and forecast outputs.
#'
#' @format A character vector containing `"covid"`, `"flu"`, and `"rsv"`.

disease_names <- c("covid", "flu", "rsv")

#' Parse model run directory path.
#'
#' Parse path to a model run directory
#' (i.e. a directory representing a run for a
#' particular location, disease, and reference
#' date, and extract key quantities of interest.
#'
#' @param model_run_dir_path Path to parse.
#' @return A tibble containing `location` and canonical `disease`.
#' Training window information is stored in each fit's metadata.json.
#'
#' @export
parse_model_run_dir_path <- function(model_run_dir_path) {
  if (!all(fs::path_file(model_run_dir_path) %in% disease_names)) {
    stop("Invalid disease directory")
  }
  tibble::tibble(
    location = fs::path_file(fs::path_dir(model_run_dir_path)),
    disease = fs::path_file(model_run_dir_path)
  )
}
