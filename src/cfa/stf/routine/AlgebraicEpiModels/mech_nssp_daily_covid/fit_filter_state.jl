# Fit the model to the settled days of one NSSP version and save the filter state.
#
#   julia --project=. --threads=4 fit_filter_state.jl --triangle=triangle.csv --location=ny \
#       --population=19453561 --filter-state-dir=out/NY [--config=config.toml] [--version-date=YYYY-MM-DD] \
#       [--climatology=indoor_activity_climatology.csv] [--revision-margin-days=0] \
#       [--diagnostic-samples=samples.parquet]

using ConfigurableEpi
using CSV
using DataFramesMeta: DataFrame
using Dates
import TOML

include(joinpath(@__DIR__, "model.jl"))
include(joinpath(@__DIR__, "runner.jl"))
using .MechNSSPDaily

function main(args)
    cli = parse_cli(
        args; required = ["triangle", "location", "population", "filter-state-dir"],
        defaults = Dict("config" => joinpath(@__DIR__, "config.toml"), "revision-margin-days" => "0"),
    )
    config = TOML.parsefile(cli["config"])
    triangle = prepare_triangle(DataFrame(CSV.File(cli["triangle"])), cli["location"])
    version_date = haskey(cli, "version-date") ? Date(cli["version-date"]) : maximum(triangle.as_of)
    hooks = (;
        MechNSSPDailyModel.parse_epi_config, MechNSSPDailyModel.default_priors,
        MechNSSPDailyModel.default_learned, MechNSSPDailyModel.build_model,
    )
    fit = fit_filter_state(
        hooks, triangle, config;
        location = cli["location"], population = parse(Float64, cli["population"]), version_date,
        filter_state_dir = cli["filter-state-dir"],
        climatology = haskey(cli, "climatology") ? load_indoor_activity_climatology(cli["climatology"]) : nothing,
        revision_margin_days = parse(Int, cli["revision-margin-days"]),
        diagnostic_forecast = haskey(cli, "diagnostic-samples"),
        provenance = Dict{String, Any}("config" => basename(cli["config"]), "triangle" => basename(cli["triangle"])),
    )
    if haskey(cli, "diagnostic-samples")
        write_forecast_samples(
            cli["diagnostic-samples"],
            forecast_sample_rows(
                fit.samples, fit.target_dates;
                geo_value = uppercase(cli["location"]), disease = config["disease"],
                variable = "observed_ed_visits", resolution = "daily",
            ),
        )
    end
    @info "saved filter state" filter_state_dir = fit.filter_state_dir filter_state_date = fit.filter_state_date version_date
    return fit
end

abspath(PROGRAM_FILE) == @__FILE__() && main(ARGS)
