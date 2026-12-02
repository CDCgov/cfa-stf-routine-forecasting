# Load a saved filter state, assimilate a newer vintage and write the forecast draws.
#
#   julia --project=. --threads=4 resume_forecast.jl --state-dir=states/NY --json-input=input.json \
#       --output-dir=out [--seed=2026]
#
# The JSON input holds one nowcast-corrected vintage: `dates`, `observations` (`null` for a gap),
# `raw_observations`, `reporting_fractions`, `report_date` and optionally `forecast_through`.

using ConfigurableEpi
using DataFramesMeta: DataFrame
using Dates
import JSON3
import TOML

include(joinpath(@__DIR__, "model.jl"))
include(joinpath(@__DIR__, "runner.jl"))
using .MechNSSPDaily

function main(args)
    cli = parse_cli(args; required = ["state-dir", "json-input", "output-dir"])
    input = JSON3.read(read(cli["json-input"], String))
    optional(values) = Union{Missing, Float64}[v === nothing ? missing : Float64(v) for v in values]
    data = DataFrame(
        date = Date.(String.(input.dates)), counts = optional(input.observations),
        raw_counts = optional(input.raw_observations), reporting_fraction = optional(input.reporting_fractions),
    )
    hooks = (;
        MechNSSPDailyModel.parse_epi_config, MechNSSPDailyModel.default_priors,
        MechNSSPDailyModel.default_learned, MechNSSPDailyModel.build_model,
    )
    forecast = resume_forecast(
        hooks, cli["state-dir"], data;
        report_date = Date(String(input.report_date)),
        forecast_through = haskey(input, :forecast_through) ? Date(String(input.forecast_through)) : nothing,
        seed = haskey(cli, "seed") ? parse(Int, cli["seed"]) : nothing,
    )
    mkpath(cli["output-dir"])
    write_forecast_samples(joinpath(cli["output-dir"], "samples.parquet"), forecast.rows)
    open(io -> TOML.print(io, forecast.diagnostics; sorted = true), joinpath(cli["output-dir"], "resume_diagnostics.toml"), "w")
    @info "forecast written" output_dir = cli["output-dir"] diagnostics = forecast.diagnostics
    return forecast
end

abspath(PROGRAM_FILE) == @__FILE__() && main(ARGS)
