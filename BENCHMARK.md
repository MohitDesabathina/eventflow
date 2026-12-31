# Replay microbenchmark

Intel i5-12500T, Windows 11, Temurin 21.0.13.1+2. 200 compensated sagas, 1,400 events. Rebuild the newest seven-event H2 projection repeatedly in memory. Ten warmups then 100 observations. Nearest rank p50 1.3809 ms, p95 3.3013 ms, p99 4.0806 ms. New runs write nanoseconds to `target/latency.csv`. Excludes HTTP, disk and broker latency.

The timer starts after choosing the saga ID. It includes receipt validation and the projection update. The other 199 sagas provide background data. Replaying the entire journal would be a different workload.

## Reproduce locally

After setup, run `verify.bat full` in the project root on Windows. The CSV is generated locally. The original run’s `evidence/latency.csv` is absent from this checkout, so the reported figures are historical and cannot be recomputed from the repository alone. To check a new run, sort the nanoseconds, select one-based ranks `ceil(n × p / 100)` for p = 50, 95 and 99, and divide by 1,000,000 for milliseconds.
