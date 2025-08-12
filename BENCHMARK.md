# Replay microbenchmark
Intel i5-12500T, Windows 11, Temurin 21.0.13.1+2. mvnw.cmd -Dfull=true test. 200 compensated sagas, 1,400 events. Rebuild the newest seven-event H2 projection repeatedly in memory. Ten warmups then 100 observations. Nearest rank p50 1.3809 ms, p95 3.3013 ms, p99 4.0806 ms. Raw ns in evidence/latency.csv. Excludes HTTP, disk and broker latency.
