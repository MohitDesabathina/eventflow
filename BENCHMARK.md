# Replay microbenchmark

The [CI workflow](.github/workflows/ci.yml) measures the following operation on a shared GitHub runner.

**Rebuild one seven-event order projection** · 100 samples from `target/latency.csv`.

Open a successful [workflow run](https://github.com/MohitDesabathina/eventflow/actions/workflows/ci.yml) to see p50, p95 and p99 in milliseconds. The summary sorts nanoseconds and takes one-based rank `ceil(n × p / 100)`. The measurement step also prints the numeric samples in its log. Timing varies with runner load. The check validates the sample count and format, without a latency threshold.

## Historical workstation results

The original raw files are unavailable in this checkout. The figures below describe a separate run and cannot be verified from the new CI timings.

Intel i5-12500T, Windows 11, Temurin 21.0.13.1+2. 200 compensated sagas, 1,400 events. Rebuild the newest seven-event H2 projection repeatedly in memory. Ten warmups then 100 observations. Nearest rank p50 1.3809 ms, p95 3.3013 ms, p99 4.0806 ms. New runs write nanoseconds to `target/latency.csv`. Excludes HTTP, disk and broker latency.

The timer starts after choosing the saga ID. It includes receipt validation and the projection update. The other 199 sagas provide background data. Replaying the entire journal would be a different workload.

## Reproduce locally

After setup, run `verify.bat full` in the project root on Windows. The CSV is generated locally. The original run’s `evidence/latency.csv` is absent from this checkout, so the reported figures are historical and cannot be recomputed from the repository alone. To check a new run, sort the nanoseconds, select one-based ranks `ceil(n × p / 100)` for p = 50, 95 and 99, and divide by 1,000,000 for milliseconds.
