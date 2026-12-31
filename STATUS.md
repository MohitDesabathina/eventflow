# Development notes

GitHub records December 30, 2026 (UTC) as the creation date of this repository. Earlier commit dates include reconstructed milestones and cannot establish the original development timeline. For example, the [version of SPEC.md recorded on 2025-01-12](https://github.com/MohitDesabathina/eventflow/blob/a2cbcd2186aa3c9bf0fd93c3ccffbdc8605fb451/SPEC.md) contains a reference to 2026-12-29.

Earlier work logs refer to “Agent 2.” The [documentation change](https://github.com/MohitDesabathina/eventflow/commit/04a9a8d19e91d351a24ab634e4eb6ad1a59731ee) preserves the original wording in its diff. That label does not identify the author of individual code changes.

OpenAI Codex assisted with documentation and CI configuration. See the [workflow](.github/workflows/ci.yml) for the checks it runs and [GitHub Actions](https://github.com/MohitDesabathina/eventflow/actions/workflows/ci.yml) for results by commit. The [benchmark notes](BENCHMARK.md) describe the available measurements.

## Historical log

The entries below retain the original build notes. Pending tasks, local paths and packaging results reflect those runs. Some referenced files are outside this repository. Follow the [README](README.md) for current instructions.

# IMPLEMENTING | New app. Approval row inspected. Next implement and test core workflow.
Corrected ambiguous JUnit Order import. Full Maven test exit 0 8/8 17.944s evidence/workflow2.log. Kafka cleanup warning as in 34. Next launcher.
Offline setup 641 entries and probe.ps1 exit 0 two launches 13.284 and 12.388s. Seven events replayed on both. Inspected both themes. Added registry contract test. Next clean packaging.
 
## VERIFYING | independent audit pending
Windows Lite clean release via pwsh -NoProfile -File release.ps1 in .release/a5d1d55/Test é. See steps.txt and per-step logs in parent. Offline setup 14.877s, fast 9.444s (7 enabled), full 16.557s (9 passed, 0 skipped), launcher 25.694s. All exit 0. Three orders and seven compensation events replayed on both launches. Before and after manifest hash F57DFF145BC4DD98C78705C7D5D7221F91C7FD312AC0DC419A45A31B3194F9B4. Both ZIPs SHA-256 C7DD57D90BF500C892342543DC723A985F1D2B34B54260E6CC2E7B936C924EB7. Live status appended after packaging.
node ../../.tools-reverse/keyboard32.cjs exit 0 (.release/keyboard.log). Edge visible focus and Space through theme and form to SHIPPED. No screen-reader audit. Review OSV flags and Kafka temporary checkpoint cleanup AccessDeniedException. Docker, Redis, Mac runtime, clean online install from empty host, physical power loss, exhaustive corruption and dependency tamper cases NOT RUN. See review draft and SPEC.
The original ZIPs and TRANSFER.sha256 predate these changes.
