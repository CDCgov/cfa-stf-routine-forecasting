# R postprocessing reference data

These TSVs were generated before the Python migration from commit `25bf18388d290a9c8d522445ef88e811f0eea461` using R 4.6.1, forecasttools 0.1.8.9000, hubUtils 1.2.1, and ggdist 3.3.3.9000.

`samples.tsv` contains the Cartesian product of daily/epiweekly resolutions, the four supported forecast variables, three dates around the reference date 2026-09-02, and four draws.
Draw values are `(0, 1, 1, 9)`, multiplied by 0.01 for proportions.
The variables map to diseases `(covid, flu, rsv, covid)`.
The fixture includes chain and iteration identifiers to check pooling.

`hub_samples.tsv` and `hub_quantiles.tsv` were produced by `raw_samples_to_prelim` followed by `prelim_to_hub_samples` or `prelim_to_hub_quantiles`, with model identifier `reference_model`.
Quantile output has the column order returned by hubUtils, which differs from sample output.
Combined output uses the quantile column order.

`ci.tsv` was produced by dropping draw/chain/iteration columns, grouping by every column except `.value`, and calling `ggdist::median_qi(.width = c(0.5, 0.8, 0.95))`.
TSV readers in the tests specify the numeric types originally stored in Parquet.
