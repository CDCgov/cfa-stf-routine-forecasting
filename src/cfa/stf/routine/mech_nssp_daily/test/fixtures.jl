# The synthetic triangle and smoke-size configuration the tests use.
using ConfigurableEpi, Dates, DataFramesMeta

const REPORT_DATES = Date.(["2024-10-02", "2024-10-09", "2024-10-16"])
const CLIMATOLOGY = Dict("ny" => 1 .+ 0.1 .* cos.(2π .* (1:52) ./ 52))
const POPULATION = 19_453_561.0

# Each vintage reports through the day before its report date, the last two days provisional.
function triangle_rows(; first_date = Date("2024-07-01"))
    rows = NamedTuple[]
    for report_date in REPORT_DATES, date in first_date:Day(1):(report_date - Day(1))
        level = 60 + 10 * sin(Dates.value(date - first_date) / 9)
        raw = round(Int, level * (0.8, 1.1, 1.0, 1.0, 1.05, 1.15, 0.9)[dayofweek(date)])
        provisional = date >= report_date - Day(2)
        push!(
            rows, (;
                date, as_of = report_date, location = "ny", target = "ed_visit_count",
                observation = provisional ? round(Int, raw / 0.8) : raw,
                raw_observation = provisional ? round(Int, 0.8 * raw) : raw,
                reporting_fraction = provisional ? 0.8 : 1.0,
            )
        )
    end
    return DataFrame(rows)
end

weekday_epi() = Dict{String, Any}(
    "day_of_week" => Dict{String, Any}(
        "plugin" => Dict{String, Any}("fit_policy" => "first_vintage", "window_days" => 56, "exclude_recent_days" => 7),
    ),
)
smoke_config() = Dict{String, Any}(
    "disease" => "covid", "fit_start" => "2024-08-15", "initialisation_origin" => "2024-10-02",
    "n_ahead" => 2, "n_draws" => 10, "supersample" => 2, "seed" => 311, "epi" => weekday_epi(),
    "filter" => Dict{String, Any}("n_particles" => 20, "threads" => false),
    "hyper" => Dict{String, Any}(
        "split_mixture" => Dict{String, Any}(
            "parameters" => ["R0_baseline"], "grid_points" => 5, "grid_span" => 1.0, "score_stride" => 2,
            "score_warmup" => 3, "score" => Dict{String, Any}("horizons" => [1, 2], "draws" => 8, "pairings" => 2),
            "reference" => Dict{String, Any}("liu_west" => Dict{String, Any}("n_particles" => 40, "inflation" => 2.0)),
        ),
    ),
)
