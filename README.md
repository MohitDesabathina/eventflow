# EventFlow

Explore a Java order saga with embedded Kafka and H2. A failed dispatch triggers a refund and releases the stock reservation. The history lets you follow each step and rebuild a damaged read model.

[Implementation](src/main/java/flow/Saga.java) · [Tests](src/test/java/flow/IncidentTest.java) · [Architecture](ARCHITECTURE.md) · [Benchmark](BENCHMARK.md) · [CI runs](https://github.com/MohitDesabathina/eventflow/actions/workflows/ci.yml)

[Regression test](https://github.com/MohitDesabathina/eventflow/blob/ebe6020a02b4673e353c4e3594b117a53196e7a6/src/test/java/flow/IncidentTest.java#L61) · Projection repair rejects a forged step in the event history or a missing receipt.

> **Project history.** Published on GitHub in December 2026. The commit history includes reconstructed milestones. [Development notes](STATUS.md) explain the dates and the scope of the tests.

## Local setup

Set JAVA_HOME to Temurin 21.0.13.1+2. setup.bat then run.bat. Open the printed Tomcat loopback address. Ctrl+C stops the app. Use setup.bat offline after restoring .runtime/m.zip and locked entries in .runtime/repo. verify.bat fast runs state and persistence tests. verify.bat full adds embedded broker and performance checks. Run pwsh -File release.ps1 with Edge for packaging. Mac scripts sh setup.sh, sh run.sh, sh verify.sh fast or full are not runtime-verified.

## Try it and share feedback

Create a four-unit order with a dispatch failure. Wait for cancellation, then open its timeline. The refund should precede the stock release. Rebuild the order view and compare it with the original. Paid and reserved amounts should both finish at zero, with no extra refund.

[Report what happened](https://github.com/MohitDesabathina/eventflow/issues/new?template=feedback.yml) if a step was confusing or the result differed. Use synthetic data only. Reports are public.

[Weekly checks](https://github.com/MohitDesabathina/eventflow/actions/workflows/ci.yml?query=event%3Aschedule) are scheduled to run the full Maven test suite every Tuesday at 09:43 UTC. [Recent test runs](https://github.com/MohitDesabathina/eventflow/actions/workflows/ci.yml) include pushes and pull requests.

## Simulate an order

Choose 1–100 units and optionally a failure stage. Dispatch failure should reverse payment before releasing stock. Pick an order and select Rebuild state to reconstruct the view from receipts. No external orders. Lite only. Redis client dependency is present but a Docker and Redis profile is pending. Local machine must be trusted.

POST /api requires X-Lab set to local and JSON with UUID id, units and fault (NONE, STOCK, PAYMENT or DISPATCH). Reuse the same ID and input after a lost response. Conflicting reuse returns 409. GET /api, GET /api/{id} and GET /api/schema expose status, events and schema bindings. POST /api/{id}/replay requires the same custom header.

## Workflow audit and recovery
Select a workflow and inspect each transition and receipt. GET /api/{id}/audit compares durable history to projected paid and reserved amounts. The rebuild action POST /api/{id}/replay?expectedReceipts=N rejects stale counts and invalid chains. It updates only the projection. Export downloads the selected order timeline.
